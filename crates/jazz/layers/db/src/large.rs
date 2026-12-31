//! Chunked large values in SQLite cells (SPEC §19).
//!
//! `string`, `json` and `bytes` columns use the large-value format of
//! `jazz_types::large_values`. Each cell keeps its SQLite storage class:
//!
//! - an inline string or JSON value is TEXT, its UTF-8 bytes;
//! - an inline bytes value is a BLOB, its bytes;
//! - a chunked value (above the inline threshold) is an INTEGER,
//!   `epoch * EPOCH_CELL_SPAN + n`: the tree of `_jazz_lv_epoch` row
//!   `epoch` with that epoch's first `n` edits applied.
//!
//! `typeof(cell) = 'integer'` is the chunked arm, so the schema, the
//! refcount triggers and every compiled query use only SQL built-ins and
//! run on any SQLite (vanilla builds such as Cloudflare D1 or Durable
//! Objects included): no collation, no functions. Queries never read a
//! chunked value's bytes: such a cell equals only itself, takes part in no
//! range or `contains`, and sorts before every inline value (SPEC 19.5).
//! Epochs and chunks live in the same
//! database, so a row, its epoch and the chunks they reference commit in
//! one transaction; reference counts are kept by triggers on every table
//! that has a large-capable column. With a chunk store
//! ([`crate::chunk_store`]) the bytes of settled leaves move out of the
//! file on tick; their metadata stays.

#[cfg(feature = "sqlite")]
use crate::storage::DefaultConnection;
use crate::storage::SqlConnection;
use crate::storage::Storage;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use crate::storage::Cell as ValueRef;
use crate::storage::OptionalExtension;
use bytes::Bytes;
use jazz_types::large_values::{
    self as lv, AttemptError, ChunkInputs, ChunkNode, LargeValueKind, LargeValueRef,
    chunks::ChunkRequest, epoch,
};

use crate::chunk_store::{ChunkStore, NodeKey};
use crate::options::{Error, ErrorCode, Reason};
use crate::values::{Column, Sql, Table, quote, storage};

#[cfg(feature = "testing")]
thread_local! {
    static FULL_MATERIALIZATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static CELL_RANGES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many ranges of chunked or inline cells this thread has read for a
/// partial selection (a read's `select_part`), so tests can tell whether a
/// read decoded its cells at all.
#[cfg(feature = "testing")]
pub fn cell_ranges_for_test() -> usize {
    CELL_RANGES.with(std::cell::Cell::get)
}

/// How many chunked values have been rebuilt whole on this thread, so tests
/// can tell a range read from a full materialization. Per thread, so tests
/// running in parallel in one process do not count each other's reads.
#[cfg(feature = "testing")]
pub fn full_materializations_for_test() -> usize {
    FULL_MATERIALIZATIONS.with(std::cell::Cell::get)
}

/// Cells of one epoch: a chunked cell is `epoch * SPAN + n`.
const SPAN: i64 = epoch::EPOCH_CELL_SPAN;
/// Unpinned epochs a file store keeps cached.
const CACHE_EPOCHS: usize = 4096;

/// Logical bytes read per step when a value is walked window by window.
const WINDOW: u64 = 64 * 1024;
/// Verified chunk bytes a file store keeps cached, beyond those pinned by
/// the open transaction.
const CACHE_BYTES: usize = 64 * 1024 * 1024;

/// The chunk tables. Nodes are keyed by their object hash, and each read
/// verifies a node against the hash its parent or descriptor names. A branch's
/// edges to its children are kept apart from the children themselves, so
/// nodes may arrive in any order (a replica fetches parents first, an
/// upload may send leaves first) and a node is held while any stored
/// branch, epoch, pushed-node receipt or local upload lease names it.
/// A root's `base` is the descriptor of its tree (no edit tail) once this
/// store built or validated it; later descriptors over the same root are
/// checked against it instead of walking the tree again; `refs` counts
/// the epochs over it.
/// `_jazz_lv_epoch` holds a tree (`root`, and `base`, its descriptor) and
/// the edits applied on top of it (`edits`, `count` of them, encoded as
/// [`epoch`] does); `refs` counts the cells naming it. Edits are only ever
/// appended, so a cell's value never changes. An epoch no cell names is
/// deleted, releasing its root.
/// `_jazz_lv_receipt` holds nodes a session (`author`, its identity) pushed
/// ahead of the commit that references them, until that commit lands or
/// `expires` (ms); a receipt is the pusher's proof that it holds the node; `_jazz_lv_unpushed` holds nodes
/// this replica wrote that its upstream may not have yet; `_jazz_lv_upload`
/// leases a local streaming upload's nodes (`_jazz_lv_upload_node`) until
/// its row commits, it is aborted, or it goes untouched past the staging
/// policy's maximum age. `_jazz_lv_via` names, for a root a replica
/// received, the row version (`tbl` as the wire names it, `id`, `key`,
/// `seq`) its pulls cite: the upstream answers a pull only for nodes of a
/// version the reader may read (SPEC 19.8).
pub(crate) const DDL: &str = "\
CREATE TABLE IF NOT EXISTS _jazz_lv_node (hash BLOB PRIMARY KEY, bytes BLOB NOT NULL) \
 WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_edge (child BLOB NOT NULL, parent BLOB NOT NULL, \
 PRIMARY KEY (child, parent)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _jazz_lv_edge_parent ON _jazz_lv_edge (parent);
CREATE TABLE IF NOT EXISTS _jazz_lv_root (root BLOB PRIMARY KEY, refs INTEGER NOT NULL \
 DEFAULT 0, base BLOB) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_epoch (id INTEGER PRIMARY KEY, root BLOB NOT NULL, \
 base BLOB NOT NULL, edits BLOB NOT NULL, count INTEGER NOT NULL, \
 refs INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS _jazz_lv_epoch_root ON _jazz_lv_epoch (root);
CREATE TABLE IF NOT EXISTS _jazz_lv_receipt (hash BLOB NOT NULL, author BLOB NOT NULL, \
 expires INTEGER NOT NULL, PRIMARY KEY (hash, author)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _jazz_lv_receipt_expires ON _jazz_lv_receipt (expires);
CREATE TABLE IF NOT EXISTS _jazz_lv_unpushed (hash BLOB PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_upload (id BLOB PRIMARY KEY, touched INTEGER NOT NULL) \
 WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_upload_node (id BLOB NOT NULL, hash BLOB NOT NULL, \
 PRIMARY KEY (id, hash)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _jazz_lv_upload_node_hash ON _jazz_lv_upload_node (hash);
CREATE TABLE IF NOT EXISTS _jazz_lv_reclaim (root BLOB PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_via (root BLOB PRIMARY KEY, tbl TEXT NOT NULL, \
 id BLOB NOT NULL, key BLOB NOT NULL, t INTEGER NOT NULL) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS _jazz_lv_root_unreferenced AFTER UPDATE OF refs ON _jazz_lv_root \
 WHEN NEW.refs = 0 BEGIN \
 INSERT INTO _jazz_lv_reclaim (root) SELECT NEW.root \
 WHERE NOT EXISTS (SELECT 1 FROM _jazz_lv_reclaim WHERE root = NEW.root); END;
CREATE TRIGGER IF NOT EXISTS _jazz_lv_epoch_ins AFTER INSERT ON _jazz_lv_epoch BEGIN \
 INSERT INTO _jazz_lv_root (root, refs) VALUES (NEW.root, 1) \
 ON CONFLICT (root) DO UPDATE SET refs = refs + 1; END;
CREATE TRIGGER IF NOT EXISTS _jazz_lv_epoch_del AFTER DELETE ON _jazz_lv_epoch BEGIN \
 UPDATE _jazz_lv_root SET refs = refs - 1 WHERE root = OLD.root; END;
CREATE TRIGGER IF NOT EXISTS _jazz_lv_epoch_free AFTER UPDATE OF refs ON _jazz_lv_epoch \
 WHEN NEW.refs <= 0 BEGIN DELETE FROM _jazz_lv_epoch WHERE id = NEW.id; END;
";

/// The one place that counts cells against epochs. The triggers of every
/// table ([`triggers`]) insert `(cell, delta)` rows into the view, and its
/// trigger adds `delta` to the epoch a chunked cell names. Any other cell does
/// nothing here: text may look like a cell number, so this type check is what
/// keeps an epoch from being freed while a cell still names it.
///
/// SQLite keeps every trigger parsed on every connection. A check and an
/// `UPDATE` per column in each table's own triggers took most of that memory
/// in a store with many tables.
///
/// Created with the first table that needs it, not in [`DDL`]: opening a
/// store that lacks it must not write to the file.
const COUNT_DDL: &str = "\
CREATE VIEW IF NOT EXISTS _jazz_lv_count (cell, delta) AS SELECT NULL, NULL WHERE 0;
CREATE TRIGGER IF NOT EXISTS _jazz_lv_count_ins INSTEAD OF INSERT ON _jazz_lv_count \
 WHEN typeof(NEW.cell) = 'integer' BEGIN \
 UPDATE _jazz_lv_epoch SET refs = refs + NEW.delta WHERE id = NEW.cell / 4096; END;
";
const _: () = assert!(SPAN == 4096, "COUNT_DDL spells the cell span out");

/// The chunk-store queues, in a store opened with a chunk store
/// ([`crate::chunk_store`]); a store without one never has them, so its file
/// is exactly what it was before chunk stores existed.
///
/// `_jazz_lv_offload` queues leaves whose bytes are still in
/// `_jazz_lv_node`: `state` 0 is queued, 1 is a put that may have reached
/// the chunk store (recorded before the put starts, so a crash or a
/// reclamation mid-put still deletes what it wrote). Once the put
/// succeeds the node's bytes become empty, which no encoded node is, and
/// the queue row goes. `_jazz_lv_offload_delete` holds reclaimed leaves to
/// delete from the chunk store, after the reclamation committed.
const OFFLOAD_DDL: &str = "\
CREATE TABLE IF NOT EXISTS _jazz_lv_offload (hash BLOB PRIMARY KEY, state INTEGER NOT NULL) \
 WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_lv_offload_delete (hash BLOB PRIMARY KEY) WITHOUT ROWID;
";

/// Prepare a store for its chunk store, or refuse to open a store that
/// has one without it. The first open with a chunk store queues every leaf
/// the file already holds.
pub(crate) async fn open_offload<Driver: SqlConnection + Send>(
    conn: &crate::storage::Storage<Driver>,
    chunks: &Chunks,
) -> Result<(), Error> {
    let exists = crate::schema_objects::has_table(conn, "_jazz_lv_offload").await?;
    match (exists, chunks.offload_store().is_some()) {
        (true, false) => Err(unconfigured()),
        (false, false) | (true, true) => Ok(()),
        (false, true) => {
            conn.scope("jazz_lv_offload", async |conn| {
                crate::db::execute_script(conn, OFFLOAD_DDL).await?;
                conn.execute(
                    "INSERT INTO _jazz_lv_offload (hash, state) SELECT n.hash, 0 \
                 FROM _jazz_lv_node n WHERE NOT EXISTS \
                 (SELECT 1 FROM _jazz_lv_edge e WHERE e.parent = n.hash)",
                    [],
                )
                .await
                .map_err(storage)?;
                Ok(())
            })
            .await
        }
    }
}

/// Up to `limit` queued leaves that are settled (no unpushed upload,
/// receipt or upload lease holds them), marked as being put. Their bytes
/// must reach the chunk store before [`offloaded`] drops them here.
pub(crate) async fn begin_offload<Driver: SqlConnection + Send>(
    conn: &crate::storage::Storage<Driver>,
    limit: usize,
) -> Result<Vec<(NodeKey, Vec<u8>)>, Error> {
    conn.scope("jazz_lv_offload", async |conn| {
        let picked: Vec<(Vec<u8>, Vec<u8>)> = (async {
            let mut statement = conn.prepare(
                "SELECT o.hash, n.bytes FROM _jazz_lv_offload o \
                 JOIN _jazz_lv_node n ON n.hash = o.hash \
                 WHERE NOT EXISTS (SELECT 1 FROM _jazz_lv_unpushed WHERE hash = o.hash) \
                 AND NOT EXISTS (SELECT 1 FROM _jazz_lv_receipt WHERE hash = o.hash) \
                 AND NOT EXISTS (SELECT 1 FROM _jazz_lv_upload_node WHERE hash = o.hash) \
                 LIMIT ?1",
                true,
            )?;
            {
                statement
                    .query_map([limit as i64], |r| Ok((r.get(0)?, r.get(1)?)))
                    .await?
                    .collect::<_>()
                    .await
            }
        })
        .await
        .map_err(storage)?;
        let mut mark = conn
            .prepare(
                "UPDATE _jazz_lv_offload SET state = 1 WHERE hash = ?1",
                true,
            )
            .map_err(storage)?;
        let mut out = Vec::with_capacity(picked.len());
        for (hash, bytes) in picked {
            mark.execute([&hash]).await.map_err(storage)?;
            out.push((key(&hash)?, bytes));
        }
        Ok(out)
    })
    .await
}

/// A leaf's bytes reached the chunk store: drop them here, unless it was
/// reclaimed (and perhaps stored again) while the put ran.
pub(crate) async fn offloaded<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    node: &NodeKey,
) -> Result<(), Error> {
    let hash = node.hash.as_slice();
    (async {
        let mut statement = conn.prepare(
            "UPDATE _jazz_lv_node SET bytes = X'' WHERE hash = ?1 AND EXISTS \
         (SELECT 1 FROM _jazz_lv_offload WHERE hash = ?1 AND state = 1)",
            true,
        )?;
        statement.execute([hash]).await?;
        let mut statement = conn.prepare(
            "DELETE FROM _jazz_lv_offload WHERE hash = ?1 AND state = 1",
            true,
        )?;
        statement.execute([hash]).await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// Up to `limit` reclaimed leaves to delete from the chunk store.
pub(crate) async fn pending_deletes<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    limit: usize,
) -> Result<Vec<NodeKey>, Error> {
    let rows: Vec<Vec<u8>> = (async {
        let mut statement =
            conn.prepare("SELECT hash FROM _jazz_lv_offload_delete LIMIT ?1", true)?;
        {
            statement
                .query_map([limit as i64], |r| r.get(0))
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)?;
    rows.iter().map(|hash| key(hash)).collect()
}

/// A reclaimed leaf is gone from the chunk store.
pub(crate) async fn deleted<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    node: &NodeKey,
) -> Result<(), Error> {
    (async {
        let mut statement =
            conn.prepare("DELETE FROM _jazz_lv_offload_delete WHERE hash = ?1", true)?;
        statement.execute([node.hash.as_slice()]).await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

fn key(hash: &[u8]) -> Result<NodeKey, Error> {
    Ok(NodeKey {
        hash: hash
            .try_into()
            .map_err(|_| corrupt(lv::Error::MalformedNode))?,
    })
}

/// Whether `ty` (or the type a nullable wraps) is stored by this module.
/// An enum column never is: it stores tags, and a name is never long (it
/// is one of the column's variants).
pub(crate) fn large_capable(column: &Column) -> bool {
    use crate::records::ValueType;
    if column.is_enum() {
        return false;
    }
    let mut ty = &column.ty;
    while let ValueType::Nullable(inner) = ty {
        ty = inner;
    }
    matches!(ty, ValueType::String | ValueType::Bytes)
}

/// The most logical bytes a value of `column` keeps inline; a longer one
/// is chunked. Text-merge columns chunk early
/// ([`lv::TEXT_MERGE_INLINE_MAX_BYTES`]), every other column at
/// [`lv::INLINE_VALUE_MAX_BYTES`].
pub(crate) fn inline_max(column: &Column) -> usize {
    if column.merge.text_format().is_some() {
        lv::TEXT_MERGE_INLINE_MAX_BYTES
    } else {
        lv::INLINE_VALUE_MAX_BYTES
    }
}

/// The column's declared kind.
pub(crate) fn kind(column: &Column) -> LargeValueKind {
    use crate::records::ValueType;
    let mut ty = &column.ty;
    while let ValueType::Nullable(inner) = ty {
        ty = inner;
    }
    match ty {
        ValueType::Bytes => LargeValueKind::Bytes,
        _ if column.json => LargeValueKind::Json,
        _ => LargeValueKind::String,
    }
}

/// The triggers that count every chunked cell of `table`'s large-capable
/// columns, in the current and history tables, against its epoch. Plain
/// SQL: a chunked cell is an integer naming its epoch. They are also how a
/// reopened store knows which stored columns are large-capable
/// ([`stored_large_columns`]).
///
/// One trigger per event and table covers every column: each schema
/// object costs SQLite a scan of `sqlite_schema` when it is created, so a
/// trigger per column made opening a wide schema quadratic. A store that
/// gains large-capable columns later adds a set for them, named after the
/// first (`set`), beside the table's earlier ones. An update retains every
/// new epoch before it releases any old one, so an epoch that moves from
/// one column to another is never freed in between.
///
/// The triggers only pass cells on: `_jazz_lv_count` checks and counts them
/// ([`COUNT_DDL`]). Their `WHEN` spares the common write, which touches no
/// chunked cell. `cell < ''` holds for every number and for no text, blob or
/// NULL, since SQLite orders numbers before all text.
///
/// Generated only for new tables or new column sets. A store written before
/// `_jazz_lv_count` keeps its earlier triggers, which count on their own;
/// both kinds work side by side. A name already in use must fail: silently
/// skipping a foreign trigger would lose refcount updates.
pub(crate) fn triggers(table: &Table, columns: &[&Column], set: Option<&str>) -> String {
    let mut sql = String::new();
    if columns.is_empty() {
        return sql;
    }
    sql.push_str(COUNT_DDL);
    let names: Vec<String> = columns.iter().map(|c| quote(&c.stored)).collect();
    let any = |test: &dyn Fn(&str) -> String| {
        any_of(&names.iter().map(|name| test(name)).collect::<Vec<_>>())
    };
    let cells = |row: &str, by: i8| {
        names
            .iter()
            .map(|name| format!("({row}.{name}, {by})"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    for target in [table.stored.clone(), format!("{}__h", table.stored)] {
        let on = quote(&target);
        let trigger = |what: &str| match set {
            None => quote(&format!("{target}__lv_{what}")),
            Some(set) => quote(&format!("{target}__lv_{what}_{set}")),
        };
        sql.push_str(&format!(
            "CREATE TRIGGER {ins} AFTER INSERT ON {on} WHEN {} \
             BEGIN INSERT INTO _jazz_lv_count VALUES {}; END;\n\
             CREATE TRIGGER {del} AFTER DELETE ON {on} WHEN {} \
             BEGIN INSERT INTO _jazz_lv_count VALUES {}; END;\n\
             CREATE TRIGGER {upd} AFTER UPDATE OF {} ON {on} WHEN {} \
             BEGIN INSERT INTO _jazz_lv_count VALUES {}, {}; END;\n",
            any(&|name| format!("NEW.{name} < ''")),
            cells("NEW", 1),
            any(&|name| format!("OLD.{name} < ''")),
            cells("OLD", -1),
            names.join(", "),
            any(&|name| format!(
                "(NEW.{name} IS NOT OLD.{name} AND (NEW.{name} < '' OR OLD.{name} < ''))"
            )),
            cells("NEW", 1),
            cells("OLD", -1),
            ins = trigger("ins"),
            del = trigger("del"),
            upd = trigger("upd"),
        ));
    }
    sql
}

/// `tests` joined by OR as a balanced tree: a plain chain is as deep as it
/// is long, and Durable Object SQLite refuses an expression over 100 deep.
fn any_of(tests: &[String]) -> String {
    match tests {
        [test] => test.clone(),
        _ => {
            let (left, right) = tests.split_at(tests.len() / 2);
            format!("({} OR {})", any_of(left), any_of(right))
        }
    }
}

/// The stored columns of each of `tables` that the refcount triggers of
/// [`triggers`] watch: its large-capable columns, under every schema
/// version the store has held. Read from the `AFTER UPDATE OF` column
/// list of each `__lv_upd` trigger among `triggers`, the store's triggers
/// as one read of `sqlite_master` lists them
/// ([`crate::schema_objects::triggers`]): it has no index, so a read per
/// table would visit every schema object once per table. A table with none
/// is left out.
pub(crate) fn stored_large_columns(
    triggers: &[crate::schema_objects::Trigger],
    tables: &BTreeSet<String>,
) -> Result<BTreeMap<String, BTreeSet<String>>, Error> {
    let mut columns: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for trigger in triggers {
        let (table, name) = (&trigger.table, &trigger.name);
        let sql = trigger.sql.as_deref().unwrap_or_default();
        if !tables.contains(table) || !name.starts_with(&format!("{table}__lv_upd")) {
            continue;
        }
        let watched = update_of_columns(sql).ok_or_else(|| {
            Error::new(
                ErrorCode::Storage,
                format!("large value: unreadable refcount trigger {name}"),
            )
        })?;
        columns.entry(table.clone()).or_default().extend(watched);
    }
    Ok(columns)
}

/// The column list of a trigger [`triggers`] wrote:
/// `CREATE TRIGGER [IF NOT EXISTS] "name" AFTER UPDATE OF "a", "b" ON ...`.
/// The quoted name is skipped as a whole, so no name can fake the list.
fn update_of_columns(sql: &str) -> Option<Vec<String>> {
    let rest = sql
        .trim_start()
        .strip_prefix("CREATE TRIGGER ")?
        .trim_start();
    let rest = rest.strip_prefix("IF NOT EXISTS ").unwrap_or(rest);
    let (_name, rest) = quoted(rest)?;
    let mut rest = rest.trim_start().strip_prefix("AFTER UPDATE OF ")?;
    let mut columns = Vec::new();
    loop {
        let (column, after) = quoted(rest)?;
        columns.push(column);
        match after.trim_start().strip_prefix(',') {
            Some(more) => rest = more,
            None => return Some(columns),
        }
    }
}

/// A leading `"..."` identifier (doubled quotes escaped) and what follows.
fn quoted(sql: &str) -> Option<(String, &str)> {
    let mut rest = sql.trim_start().strip_prefix('"')?;
    let mut name = String::new();
    loop {
        let end = rest.find('"')?;
        name.push_str(&rest[..end]);
        rest = &rest[end + 1..];
        match rest.strip_prefix('"') {
            Some(escaped) => {
                name.push('"');
                rest = escaped;
            }
            None => return Some((name, rest)),
        }
    }
}

/// SQL: whether the cell `cell` is chunked.
pub(crate) fn chunked_sql(cell: &str) -> String {
    format!("(typeof({cell}) = 'integer')")
}

/// An inline cell of `kind`.
pub(crate) fn inline_cell(kind: LargeValueKind, bytes: Vec<u8>) -> Sql {
    match kind {
        LargeValueKind::Bytes => Sql::Blob(bytes),
        LargeValueKind::String | LargeValueKind::Json => Sql::Text(bytes),
    }
}

/// A chunked cell's epoch and prefix length.
fn split(cell: i64) -> Result<(i64, usize), Error> {
    if cell < 0 {
        return Err(corrupt(lv::Error::MalformedScalar));
    }
    Ok((cell / SPAN, (cell % SPAN) as usize))
}

/// A stored cell of a large-capable column, as its logical value.
#[derive(Debug)]
pub(crate) enum Logical<'a> {
    Inline(&'a [u8]),
    Chunked(Box<LargeValueRef>),
}

impl Logical<'_> {
    pub(crate) fn len(&self) -> u64 {
        match self {
            Logical::Inline(bytes) => bytes.len() as u64,
            Logical::Chunked(value) => value.byte_length,
        }
    }
}

fn corrupt(error: lv::Error) -> Error {
    Error::new(ErrorCode::Storage, format!("large value: {error}"))
}

const MISSING: &str = "large-value chunks are not available locally yet; they were requested \
     from upstream, so retry after the next sync tick";

pub(crate) fn missing() -> Error {
    Error::with_reason(ErrorCode::NotObserved, Reason::MissingChunks, MISSING)
}

const REFUSED: &str = "large-value chunks are not available: the upstream cannot supply them \
     (it answered that it does not hold them, or no version this replica received holds them); \
     they are asked for again after a reconnect, or once a version of the row that may hold \
     them arrives";

/// Chunks the upstream cannot supply ([`Chunks::refuse`]): still missing,
/// but not on their way.
fn refused() -> Error {
    Error::with_reason(ErrorCode::NotObserved, Reason::MissingChunks, REFUSED)
}

/// An offloaded node its chunk store does not hold: data loss, not demand.
fn lost() -> Error {
    Error::new(
        ErrorCode::Storage,
        "large value: a node this store moved to its chunk store is missing from it",
    )
}

fn unconfigured() -> Error {
    Error::new(
        ErrorCode::Storage,
        "large value: this store keeps nodes in a chunk store, but none was configured; \
         open it with the chunk store it was written with",
    )
}

/// Whether `error` is a statement that needed chunks this store lacks.
pub(crate) fn is_missing(error: &Error) -> bool {
    error.reason == Some(Reason::MissingChunks)
}

/// Verified chunks this process has read or written, and the way to read
/// the rest. Shared by the database connection's commit hooks and by Rust
/// code that decodes cells.
pub(crate) struct Chunks {
    state: Mutex<State>,
    /// Where settled leaf bytes live when not in the file
    /// ([`crate::chunk_store`]).
    store: Option<Arc<dyn ChunkStore>>,
    /// The host runs chunk-store I/O ([`crate::db::Db::take_chunk_io`]),
    /// not the tick.
    host_io: bool,
}

/// Batch ids, unique in the process, so a batch handed back to a store
/// that did not hand it out is refused.
static NEXT_BATCH: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[async_trait::async_trait(?Send)]
pub(crate) trait ChunkReader: Send + Sync {
    async fn epoch(&self, id: i64) -> Result<Option<(Vec<u8>, Vec<u8>, i64)>, Error>;
    async fn node(&self, request: &ChunkRequest) -> Result<Option<(Vec<u8>, Vec<u8>)>, Error>;
}

#[async_trait::async_trait(?Send)]
impl<C: SqlConnection + Send> ChunkReader for futures::lock::Mutex<Storage<C>> {
    async fn epoch(&self, id: i64) -> Result<Option<(Vec<u8>, Vec<u8>, i64)>, Error> {
        let reader = self.lock().await;
        let found: Option<(Vec<u8>, Vec<u8>, i64)> = (async {
            let mut statement = reader.prepare(
                "SELECT base, edits, count FROM _jazz_lv_epoch WHERE id = ?1",
                true,
            )?;
            {
                statement
                    .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .await
                    .optional()
            }
        })
        .await
        .map_err(storage)?;
        Ok(found)
    }
    async fn node(&self, request: &ChunkRequest) -> Result<Option<(Vec<u8>, Vec<u8>)>, Error> {
        let reader = self.lock().await;
        let found: Option<(Vec<u8>, Vec<u8>)> = (async {
            let mut statement = reader.prepare(
                "SELECT hash, bytes FROM _jazz_lv_node WHERE hash = ?1",
                true,
            )?;
            {
                statement
                    .query_row([&request.object_hash.as_slice()], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })
                    .await
                    .optional()
            }
        })
        .await
        .map_err(storage)?;
        Ok(found)
    }
}
struct State {
    nodes: HashMap<[u8; 32], Cached>,
    /// Epochs read or written here, by id. An epoch only grows, so a cached
    /// copy answers every cell that names a prefix it holds.
    epochs: HashMap<i64, CachedEpoch>,
    /// Unpinned cached bytes, and the bound on them (`None` for an
    /// in-memory store, whose cache is its only readable copy).
    bytes: usize,
    budget: Option<usize>,
    clock: u64,
    /// A second, read-only connection to a file store.
    reader: Option<Arc<dyn ChunkReader>>,
    /// Chunks a statement needed and nothing local holds.
    demand: BTreeSet<ChunkRequest>,
    /// Chunks the upstream cannot supply (the replica's unavailable nodes,
    /// which it keeps in step): a read that needs one fails with why
    /// ([`refused`]) rather than as plain demand, until they are asked for
    /// again ([`Chunks::clear_refused`]). Consulted only by reads, for
    /// nodes nothing local holds; answering a pull never consults it.
    refused: BTreeSet<ChunkRequest>,
    /// The base-tree byte ranges reads of a value (by root) waited on:
    /// the next pull asks for each range whole (SPEC 19.8).
    spans: HashMap<[u8; 32], std::ops::Range<u64>>,
    /// Offloaded nodes a statement needed that the chunk store could not
    /// answer at once: the next fetch reads them.
    fetch: BTreeSet<ChunkRequest>,
    /// Offloaded nodes a fetch is out for, in either of a host's lanes or
    /// a read's own: not handed to another fetch until it lands
    /// ([`Chunks::landed`]) or is dropped ([`Chunks::want_again`]). A read
    /// that waits on one while it is out keeps it in `fetch`.
    in_flight: BTreeSet<ChunkRequest>,
    /// Offloaded nodes the host's last batch failed to fetch, with why:
    /// reads that need them are refused with that error rather than left
    /// waiting, until the next batch starts and asks again. A store that
    /// failed for a while (a token, a permission, the network) serves
    /// again once it is fixed.
    failed: BTreeMap<ChunkRequest, Error>,
    /// The batch of chunk-store work that is out, if one is: one at a
    /// time, so a delete never overtakes the put it undoes.
    batch: Option<u64>,
    /// Descriptors whose edit tail replayed here in full, so are valid:
    /// by the digest of their tail base, then tail length, the digests of
    /// base and tail ([`lv::edit_tail_digests`]). A later descriptor that
    /// extends one replays only its own further edits
    /// ([`Chunks::validated_prefix`]).
    validated_tails: HashMap<[u8; 32], HashMap<usize, HashSet<[u8; 32]>>>,
    /// How many digests `validated_tails` holds.
    validated_count: usize,
    /// Counts fetches answered (installed or failed) and failures
    /// forgotten: a read that waited on offloaded nodes may answer now.
    answered: u64,
    /// Nodes' logical hashes as reads computed them, by object hash, with
    /// the format version and kind each was decoded as. A node's logical
    /// hash is a function of its bytes, so each later read is handed it
    /// ([`ChunkInputs::install_logical_hash`]) and still checks it against
    /// what the node's parent expects, without hashing the node again.
    logical: HashMap<[u8; 32], Vec<(u8, LargeValueKind, lv::ContentHash)>>,
    /// Whole values assembled here lately, by descriptor, oldest first: a
    /// value is a function of its descriptor, so a later read of the same
    /// one copies it instead of assembling it from its nodes again
    /// ([`Chunks::value_bytes`]). A text merge reads one value several
    /// times (its base, the held value, the value it splices).
    values: VecDeque<(LargeValueRef, Arc<[u8]>)>,
    /// The bytes `values` holds.
    values_bytes: usize,
}

/// The most bytes [`State::values`] holds: a few values of a megabyte.
const VALUES_MAX_BYTES: usize = 4 << 20;

/// The most values [`State::values`] holds.
const VALUES_MAX: usize = 8;

/// The most tail digests [`State::validated_tails`] keeps (32 bytes
/// each); past it they are all dropped, and validations replay from their
/// tail bases again until they refill.
const VALIDATED_TAILS_MAX: usize = 1 << 16;

/// The most nodes [`State::logical`] keeps logical hashes for (about 100
/// bytes each); past it they are all dropped, and reads hash nodes again.
const LOGICAL_HASHES_MAX: usize = 1 << 16;

/// Where a node's verified bytes are.
enum Local {
    Found(Bytes),
    /// Nothing here holds it: demand on the upstream.
    Absent,
    /// The chunk store holds it, and answers only asynchronously.
    Fetching,
    /// This store holds it, but its bytes are gone (the chunk store it
    /// moved them to answered it does not hold them) or do not match
    /// their hash: data loss, which asking again does not cure. A failure
    /// to read the bytes (the chunk store's or the file's) is an error
    /// instead.
    Damaged(Error),
}

/// One epoch row.
#[derive(Clone)]
struct CachedEpoch {
    root: [u8; 32],
    base: Arc<LargeValueRef>,
    edits: Bytes,
    count: usize,
    pinned: bool,
    used: u64,
}

struct Cached {
    hash: [u8; 32],
    bytes: Bytes,
    /// Written by the open transaction: the reader connection cannot see it
    /// until commit, so it must not be evicted before then.
    pinned: bool,
    /// Fetched from the chunk store for reads that wait on it: kept until
    /// no read is waiting, so a read needing many nodes is not starved by
    /// evicting the first it fetched.
    held: bool,
    used: u64,
}

impl Chunks {
    /// With a reader the cache can evict persisted nodes and reload them on demand.
    pub(crate) fn new(
        reader: Option<Arc<dyn ChunkReader>>,
        store: Option<Arc<dyn ChunkStore>>,
        host_io: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                nodes: HashMap::new(),
                epochs: HashMap::new(),
                bytes: 0,
                budget: reader.as_ref().map(|_| CACHE_BYTES),
                clock: 0,
                reader,
                demand: BTreeSet::new(),
                refused: BTreeSet::new(),
                spans: HashMap::new(),
                fetch: BTreeSet::new(),
                in_flight: BTreeSet::new(),
                failed: BTreeMap::new(),
                batch: None,
                answered: 0,
                validated_tails: HashMap::new(),
                validated_count: 0,
                logical: HashMap::new(),
                values: VecDeque::new(),
                values_bytes: 0,
            }),
            store,
            host_io,
        })
    }

    /// How many leading edits of `value`'s tail need no replay: the longest
    /// prefix that, with `value`'s tail base, was the whole tail of a
    /// descriptor noted valid here ([`Self::note_validated_tail`]). 0 when
    /// there is none. Digests are computed outside the cache's lock.
    fn validated_prefix(&self, value: &LargeValueRef) -> usize {
        let Ok((base, _)) = lv::edit_tail_digests(value, |_, _| false) else {
            return 0;
        };
        let lengths: BTreeSet<usize> = {
            let state = self.state.lock().expect("chunk cache");
            match state.validated_tails.get(&base) {
                Some(lengths) => lengths.keys().copied().collect(),
                None => return 0,
            }
        };
        let Ok((_, prefixes)) = lv::edit_tail_digests(value, |_, length| lengths.contains(&length))
        else {
            return 0;
        };
        let state = self.state.lock().expect("chunk cache");
        let Some(known) = state.validated_tails.get(&base) else {
            return 0;
        };
        prefixes
            .iter()
            .rev()
            .find(|(length, digest)| known.get(length).is_some_and(|set| set.contains(digest)))
            .map_or(0, |(length, _)| *length)
    }

    /// Note that `value` is valid: its tail replayed here over its
    /// authenticated tree. Only the authority asks
    /// [`Self::validated_prefix`].
    fn note_validated_tail(&self, value: &LargeValueRef) {
        let length = value.edit_tail.len();
        if length == 0 {
            return;
        }
        let Ok((base, prefixes)) = lv::edit_tail_digests(value, |_, at| at == length) else {
            return;
        };
        let Some(&(_, digest)) = prefixes.last() else {
            return;
        };
        let mut state = self.state.lock().expect("chunk cache");
        if state.validated_count >= VALIDATED_TAILS_MAX {
            state.validated_tails.clear();
            state.validated_count = 0;
        }
        let new = state
            .validated_tails
            .entry(base)
            .or_default()
            .entry(length)
            .or_default()
            .insert(digest);
        if new {
            state.validated_count += 1;
        }
    }

    /// Note `next`, made by replaying one edit over `held`, as valid only
    /// when `held` itself was proven here: its tail is empty (its tree is
    /// checked wherever it is stored) or was replayed here. A cell stored
    /// without a replay so never vouches for an extension of it.
    pub(crate) fn note_derived_tail(&self, held: &LargeValueRef, next: &LargeValueRef) {
        if self.validated_prefix(held) == held.edit_tail.len() {
            self.note_validated_tail(next);
        }
    }

    /// Hand a read the logical hashes earlier reads computed for the node
    /// it is about to install.
    fn hand_in_logical_hashes(&self, request: &ChunkRequest, inputs: &mut ChunkInputs) {
        let state = self.state.lock().expect("chunk cache");
        for &(format, kind, hash) in state
            .logical
            .get(&request.object_hash)
            .into_iter()
            .flatten()
        {
            inputs.install_logical_hash((request.clone(), format, kind), hash);
        }
    }

    /// Keep the logical hashes a read computed, for later reads.
    fn keep_logical_hashes(&self, fresh: Vec<(lv::LogicalKey, lv::ContentHash)>) {
        if fresh.is_empty() {
            return;
        }
        let mut state = self.state.lock().expect("chunk cache");
        for ((request, format, kind), hash) in fresh {
            if state.logical.len() >= LOGICAL_HASHES_MAX {
                state.logical.clear();
            }
            let known = state.logical.entry(request.object_hash).or_default();
            if !known.iter().any(|&(f, k, _)| f == format && k == kind) {
                known.push((format, kind, hash));
            }
        }
    }

    /// Cache a node the open transaction wrote.
    fn put(&self, request: &ChunkRequest, bytes: Bytes) {
        let mut state = self.state.lock().expect("chunk cache");
        state.clock += 1;
        let used = state.clock;
        let old = state.nodes.insert(
            request.object_hash,
            Cached {
                hash: request.object_hash,
                bytes,
                pinned: true,
                held: false,
                used,
            },
        );
        if let Some(old) = old
            && !old.pinned
        {
            state.bytes -= old.bytes.len();
        }
    }

    /// The chunk store, if this store has one.
    pub(crate) fn store(&self) -> Option<&Arc<dyn ChunkStore>> {
        self.store.as_ref()
    }

    /// Whether the host runs chunk-store I/O.
    pub(crate) fn host_io(&self) -> bool {
        self.host_io
    }

    /// The chunk store settled leaves move to, if they move: a store in
    /// memory keeps its nodes in its cache whatever holds them, so it keeps
    /// them in SQLite too.
    pub(crate) fn offload_store(&self) -> Option<&Arc<dyn ChunkStore>> {
        self.store.as_ref().filter(|_| !self.in_memory())
    }

    /// Want `requests` again: their fetch was dropped before it was
    /// answered.
    pub(crate) fn want_again(&self, requests: Vec<ChunkRequest>) {
        let mut state = self.state.lock().expect("chunk cache");
        for request in &requests {
            state.in_flight.remove(request);
        }
        state.fetch.extend(requests);
    }

    /// The fetches of `requests` were answered (installed, or failed): they
    /// are no longer out, and what waited on them has its answer.
    pub(crate) fn landed(&self, requests: &[ChunkRequest]) {
        let mut state = self.state.lock().expect("chunk cache");
        state.answered += 1;
        for request in requests {
            state.in_flight.remove(request);
            state.fetch.remove(request);
        }
    }

    /// Record that a read waits on an offloaded node.
    fn want(&self, request: &ChunkRequest) {
        let mut state = self.state.lock().expect("chunk cache");
        state.fetch.insert(request.clone());
    }

    /// Whether reads wait on nodes only the chunk store can answer, to be
    /// fetched or out.
    pub(crate) fn has_fetch(&self) -> bool {
        let state = self.state.lock().expect("chunk cache");
        !state.fetch.is_empty() || !state.in_flight.is_empty()
    }

    /// Start a batch: its id and the nodes reads are waiting on, or `None`
    /// if another batch is out. With nothing waiting, nodes kept for
    /// earlier waiting reads may be evicted again.
    /// `fetches: false` takes none of them (the host holds its fetches
    /// back), and keeps what was kept.
    pub(crate) fn begin_fetch(&self, fetches: bool) -> Option<(u64, Vec<ChunkRequest>)> {
        let mut state = self.state.lock().expect("chunk cache");
        if state.batch.is_some() {
            return None;
        }
        let batch = NEXT_BATCH.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        state.batch = Some(batch);
        if !fetches {
            return Some((batch, Vec::new()));
        }
        if state.fetch.is_empty() && state.in_flight.is_empty() {
            for node in state.nodes.values_mut() {
                node.held = false;
            }
            state.evict();
        }
        Some((batch, state.take_wanted()))
    }

    /// The nodes reads wait on, for a read that fetches them itself. Unlike
    /// [`Self::begin_fetch`] this runs beside a host's batch: a fetch never
    /// reorders a put and the delete that undoes it.
    pub(crate) fn take_fetch(&self) -> Vec<ChunkRequest> {
        self.state.lock().expect("chunk cache").take_wanted()
    }

    /// [`State::answered`].
    pub(crate) fn answered(&self) -> u64 {
        self.state.lock().expect("chunk cache").answered
    }

    /// The batch that is out, if one is.
    pub(crate) fn outstanding(&self) -> Option<u64> {
        self.state.lock().expect("chunk cache").batch
    }

    /// End `batch`, which [`Self::begin_fetch`] started; `unfetched` (what
    /// it was to fetch and did not) is fetched by the next one. Puts it
    /// marked are picked again by the next batch, and deletes stay queued
    /// until one succeeds, so a batch that ends without running loses
    /// nothing.
    pub(crate) fn end_fetch(&self, batch: u64, unfetched: Vec<ChunkRequest>) {
        let mut state = self.state.lock().expect("chunk cache");
        if state.batch == Some(batch) {
            state.batch = None;
            for request in &unfetched {
                state.in_flight.remove(request);
            }
            state.fetch.extend(unfetched);
        }
    }

    /// The upstream cannot supply `request`: reads that need it fail with
    /// that until [`Self::clear_refused`].
    pub(crate) fn refuse(&self, request: &ChunkRequest) {
        let mut state = self.state.lock().expect("chunk cache");
        state.refused.insert(request.clone());
    }

    fn is_refused(&self, request: &ChunkRequest) -> bool {
        let state = self.state.lock().expect("chunk cache");
        state.refused.contains(request)
    }

    /// Refused chunks may be supplied now (a new session, or a version
    /// that may hold them): reads of them ask again.
    pub(crate) fn clear_refused(&self) {
        let mut state = self.state.lock().expect("chunk cache");
        state.refused.clear();
    }

    /// Forget the last batch's failed fetches, so reads of them ask again;
    /// whether there were any.
    pub(crate) fn clear_failed(&self) -> bool {
        let mut state = self.state.lock().expect("chunk cache");
        let any = !state.failed.is_empty();
        state.failed.clear();
        if any {
            state.answered += 1;
        }
        any
    }

    /// Whether no batch ever fetches for this store: it has no chunk
    /// store, or one that always answers at once
    /// ([`ChunkStore::always_answers_now`]).
    pub(crate) fn never_fetches(&self) -> bool {
        self.store
            .as_ref()
            .is_none_or(|store| store.always_answers_now())
    }

    /// Refuse reads of `request` with `error` until the next batch starts:
    /// the host's batch failed to fetch it.
    pub(crate) fn fetch_failed(&self, request: &ChunkRequest, error: Error) {
        let mut state = self.state.lock().expect("chunk cache");
        state.failed.insert(request.clone(), error);
    }

    /// Install what the chunk store answered for an offloaded node; one it
    /// answered it does not hold is data loss.
    pub(crate) fn install_from_store(
        &self,
        request: &ChunkRequest,
        bytes: Option<Bytes>,
    ) -> Result<(), Error> {
        let Some(bytes) = bytes else {
            return Err(lost());
        };
        let mut state = self.state.lock().expect("chunk cache");
        if lv::object_hash(&bytes).0 != request.object_hash {
            return Err(corrupt(lv::Error::ObjectHashMismatch));
        }
        state.clock += 1;
        let used = state.clock;
        state.bytes += bytes.len();
        let old = state.nodes.insert(
            request.object_hash,
            Cached {
                hash: request.object_hash,
                bytes,
                pinned: false,
                held: true,
                used,
            },
        );
        if let Some(old) = old
            && !old.pinned
        {
            state.bytes -= old.bytes.len();
        }
        Ok(())
    }

    /// Cache a prepared value's nodes ahead of storing them.
    pub(crate) fn cache_pinned(&self, prepared: &lv::PreparedLargeValue) {
        for chunk in &prepared.staged_chunks {
            self.put(
                &ChunkRequest {
                    object_hash: chunk.node_ref.object_hash.0,
                },
                Bytes::from(chunk.encoded.clone()),
            );
        }
    }

    /// Forget a reclaimed node, and the epochs over it (which were
    /// deleted before it could be).
    fn forget(&self, hash: &[u8; 32]) {
        let mut state = self.state.lock().expect("chunk cache");
        if let Some(old) = state.nodes.remove(hash)
            && !old.pinned
        {
            state.bytes -= old.bytes.len();
        }
        state.epochs.retain(|_, epoch| epoch.root != *hash);
        // A reclaimed value reads as absent again (its bytes, a deleted
        // value's plaintext, leave memory with it).
        let mut dropped = 0;
        state.values.retain(|(value, bytes)| {
            let gone = value.root.object_hash.0 == *hash;
            if gone {
                dropped += bytes.len();
            }
            !gone
        });
        state.values_bytes -= dropped;
    }

    /// Cache an epoch the open transaction wrote.
    fn put_epoch(&self, id: i64, base: &LargeValueRef, edits: &[u8], count: usize) {
        let mut state = self.state.lock().expect("chunk cache");
        state.clock += 1;
        let used = state.clock;
        state.epochs.insert(
            id,
            CachedEpoch {
                root: *base.root.object_hash.as_bytes(),
                base: Arc::new(base.clone()),
                edits: Bytes::copy_from_slice(edits),
                count,
                pinned: true,
                used,
            },
        );
    }

    /// The epoch `id`: from the cache, or the file.
    async fn epoch(&self, id: i64) -> Result<CachedEpoch, Error> {
        let gone = || corrupt(lv::Error::MalformedScalar);
        let reader = {
            let mut state = self.state.lock().expect("chunk cache");
            state.clock += 1;
            let used = state.clock;
            if let Some(epoch) = state.epochs.get_mut(&id) {
                epoch.used = used;
                return Ok(epoch.clone());
            }
            state.reader.clone()
        };
        let Some(reader) = reader else {
            return Err(gone());
        };
        let found = reader.epoch(id).await?;
        let mut state = self.state.lock().expect("chunk cache");
        if let Some(epoch) = state.epochs.get(&id) {
            return Ok(epoch.clone());
        }
        let used = state.clock;
        let (base, edits, count) = found.ok_or_else(gone)?;
        let base = lv::decode_large_value_ref(&base).map_err(corrupt)?;
        let epoch = CachedEpoch {
            root: *base.root.object_hash.as_bytes(),
            base: Arc::new(base),
            edits: Bytes::from(edits),
            count: usize::try_from(count).map_err(|_| gone())?,
            pinned: false,
            used,
        };
        state.epochs.insert(id, epoch.clone());
        state.evict();
        Ok(epoch)
    }

    /// The descriptor of a chunked cell: its epoch's tree with the first
    /// `n` edits as the tail.
    pub(crate) async fn descriptor(&self, cell: i64) -> Result<LargeValueRef, Error> {
        let (id, n) = split(cell)?;
        let epoch = self.epoch(id).await?;
        if n > epoch.count {
            return Err(corrupt(lv::Error::MalformedScalar));
        }
        let base = &epoch.base;
        let (tail, cursor) = epoch::decode_edits(
            base.kind,
            base.byte_length,
            base.utf16_length,
            &epoch.edits,
            Some(n),
        )
        .map_err(corrupt)?;
        let mut value = (**base).clone();
        value.edit_tail = tail;
        value.byte_length = cursor.len;
        value.utf16_length = base.utf16_length.map(|_| cursor.utf16_len);
        Ok(value)
    }

    /// A stored cell of a large-capable column as its logical value.
    pub(crate) async fn logical<'a>(&self, cell: ValueRef<'a>) -> Result<Logical<'a>, Error> {
        match cell {
            ValueRef::Text(bytes) | ValueRef::Blob(bytes) => Ok(Logical::Inline(bytes)),
            ValueRef::Integer(cell) => Ok(Logical::Chunked(Box::new(self.descriptor(cell).await?))),
            ValueRef::Null | ValueRef::Real(_) => Err(corrupt(lv::Error::MalformedScalar)),
        }
    }

    /// Close the read-only connection. The store's own connection must be
    /// the last one on the file when it closes: only the last connection
    /// checkpoints the WAL into the file and removes it, and a read-only one
    /// cannot.
    pub(crate) fn close_reader(&self) {
        self.state.lock().expect("chunk cache").reader = None;
    }

    /// The open transaction ended: its nodes are readable from the file (or
    /// were rolled back, and are unreferenced but still correct bytes).
    pub(crate) fn unpin(&self) {
        let mut state = self.state.lock().expect("chunk cache");
        for epoch in state.epochs.values_mut() {
            epoch.pinned = false;
        }
        let mut released = 0;
        for node in state.nodes.values_mut() {
            if node.pinned {
                node.pinned = false;
                released += node.bytes.len();
            }
        }
        state.bytes += released;
        state.evict();
    }

    /// Whether the cache is the store's only readable copy of its nodes.
    fn in_memory(&self) -> bool {
        self.state.lock().expect("chunk cache").budget.is_none()
    }

    /// Whether a read recorded chunks to request, beyond those `settled`
    /// accounts for, that the next send has not taken yet.
    pub(crate) fn has_demand_beyond(&self, settled: impl Fn(&ChunkRequest) -> bool) -> bool {
        let state = self.state.lock().expect("chunk cache");
        state.demand.iter().any(|request| !settled(request))
    }

    /// The chunks statements needed since the last call.
    pub(crate) fn take_demand(&self) -> BTreeSet<ChunkRequest> {
        std::mem::take(&mut self.state.lock().expect("chunk cache").demand)
    }

    /// Demand for nodes a session pulled that this relay lacks, with the
    /// span of `root`'s tree the pull asked for.
    pub(crate) fn add_demand(
        &self,
        requests: impl IntoIterator<Item = ChunkRequest>,
        span: Option<([u8; 32], std::ops::Range<u64>)>,
    ) {
        let mut state = self.state.lock().expect("chunk cache");
        state.demand.extend(requests);
        if let Some((root, span)) = span {
            state.note_span(root, span);
        }
    }

    /// The base-tree ranges reads waited on, by root.
    pub(crate) fn take_spans(&self) -> HashMap<[u8; 32], std::ops::Range<u64>> {
        std::mem::take(&mut self.state.lock().expect("chunk cache").spans)
    }

    /// [`Self::run`] for a read of `value`'s logical bytes `range`: when
    /// it waits on absent nodes, the pull for them asks for the whole
    /// range at once.
    pub(crate) async fn run_range<T>(
        &self,
        value: &LargeValueRef,
        range: std::ops::Range<u64>,
        attempt: impl FnMut(&mut ChunkInputs) -> Result<T, AttemptError>,
    ) -> Result<T, Error> {
        self.read_attempt(attempt, |_| {}, Some((value, range)))
            .await
    }

    /// The verified bytes of one node, if anything local holds it.
    async fn get(&self, request: &ChunkRequest) -> Result<Local, Error> {
        let reader = {
            let mut state = self.state.lock().expect("chunk cache");
            state.clock += 1;
            let used = state.clock;
            if let Some(node) = state.nodes.get_mut(&request.object_hash) {
                if node.hash != request.object_hash {
                    return Err(corrupt(lv::Error::ObjectHashMismatch));
                }
                node.used = used;
                return Ok(Local::Found(node.bytes.clone()));
            }
            state.reader.clone()
        };
        let Some(reader) = reader else {
            return Ok(Local::Absent);
        };
        let found = reader.node(request).await?;
        let mut state = self.state.lock().expect("chunk cache");
        if let Some(node) = state.nodes.get(&request.object_hash) {
            return Ok(Local::Found(node.bytes.clone()));
        }
        let used = state.clock;
        let Some((hash, bytes)) = found else {
            return Ok(Local::Absent);
        };
        if hash != request.object_hash {
            return Err(corrupt(lv::Error::ObjectHashMismatch));
        }
        let bytes = if bytes.is_empty() {
            // Offloaded: its bytes are in the chunk store.
            if let Some(error) = state.failed.get(request) {
                return Err(error.clone());
            }
            let Some(store) = &self.store else {
                return Err(unconfigured());
            };
            match store.get_now(&NodeKey::from(request)) {
                None => return Ok(Local::Fetching),
                Some(Ok(None)) => return Ok(Local::Damaged(lost())),
                Some(Err(error)) => return Err(error),
                Some(Ok(Some(bytes))) => bytes,
            }
        } else {
            Bytes::from(bytes)
        };
        if lv::object_hash(&bytes).0 != request.object_hash {
            return Ok(Local::Damaged(corrupt(lv::Error::ObjectHashMismatch)));
        }
        state.bytes += bytes.len();
        state.nodes.insert(
            request.object_hash,
            Cached {
                hash: request.object_hash,
                bytes: bytes.clone(),
                pinned: false,
                held: false,
                used,
            },
        );
        state.evict();
        Ok(Local::Found(bytes))
    }

    /// Run an attempt to completion against local chunks. A chunk nothing
    /// local holds is recorded as demand and fails the read.
    pub(crate) async fn run<T>(
        &self,
        attempt: impl FnMut(&mut ChunkInputs) -> Result<T, AttemptError>,
    ) -> Result<T, Error> {
        self.run_reading(attempt, |_| {}).await
    }

    /// [`Self::run`] for an attempt that validates a write: a large-value
    /// error is the write's fault (a split code point, a range past the
    /// end), so it rejects the write instead of reporting damage.
    pub(crate) async fn run_write<T>(
        &self,
        mut attempt: impl FnMut(&mut ChunkInputs) -> Result<T, AttemptError>,
    ) -> Result<T, Error> {
        let mut refused = None;
        let result = self
            .run(|inputs| match attempt(inputs) {
                Err(AttemptError::LargeValue(error)) => {
                    refused = Some(error.clone());
                    Err(AttemptError::LargeValue(error))
                }
                other => other,
            })
            .await;
        match refused {
            Some(error) => Err(Error::new(ErrorCode::WriteRejected, error.to_string())),
            None => result,
        }
    }

    /// [`Self::run`], reporting the size of each node it reads.
    async fn run_reading<T>(
        &self,
        attempt: impl FnMut(&mut ChunkInputs) -> Result<T, AttemptError>,
        read: impl Fn(usize),
    ) -> Result<T, Error> {
        self.read_attempt(attempt, read, None).await
    }

    async fn read_attempt<T>(
        &self,
        mut attempt: impl FnMut(&mut ChunkInputs) -> Result<T, AttemptError>,
        read: impl Fn(usize),
        span: Option<(&LargeValueRef, std::ops::Range<u64>)>,
    ) -> Result<T, Error> {
        let mut inputs = ChunkInputs::default();
        loop {
            match attempt(&mut inputs) {
                Ok(value) => {
                    self.keep_logical_hashes(inputs.take_fresh_logical_hashes());
                    return Ok(value);
                }
                Err(AttemptError::LargeValue(error)) => return Err(corrupt(error)),
                Err(AttemptError::Blocked) => {
                    let mut absent = Vec::new();
                    let mut fetching = Vec::new();
                    let mut any_refused = false;
                    for request in inputs.take_missing_chunks() {
                        match self.get(&request).await? {
                            Local::Found(bytes) => {
                                read(bytes.len());
                                self.hand_in_logical_hashes(&request, &mut inputs);
                                inputs.install_verified_chunk(request, bytes)
                            }
                            Local::Absent if self.is_refused(&request) => any_refused = true,
                            Local::Absent => absent.push(request),
                            Local::Fetching => fetching.push(request),
                            Local::Damaged(error) => return Err(error),
                        }
                    }
                    if any_refused || !absent.is_empty() || !fetching.is_empty() {
                        let span =
                            span.filter(|_| !absent.is_empty())
                                .and_then(|(value, range)| {
                                    let span = lv::base_byte_span(value, range).ok()??;
                                    Some((value.root.object_hash.0, span))
                                });
                        let mut state = self.state.lock().expect("chunk cache");
                        state.demand.extend(absent);
                        state.fetch.extend(fetching);
                        if let Some((root, span)) = span {
                            state.note_span(root, span);
                        }
                        // The other nodes are asked for all the same; the
                        // read cannot complete without the refused ones.
                        return Err(if any_refused { refused() } else { missing() });
                    }
                }
            }
        }
    }

    /// The whole logical value of a cell.
    pub(crate) async fn materialize(&self, cell: ValueRef<'_>) -> Result<Vec<u8>, Error> {
        match self.logical(cell).await? {
            Logical::Inline(bytes) => Ok(bytes.to_vec()),
            Logical::Chunked(value) => self.value_bytes(&value).await,
        }
    }

    /// The whole logical value of a descriptor.
    pub(crate) async fn value_bytes(&self, value: &LargeValueRef) -> Result<Vec<u8>, Error> {
        if let Some(bytes) = self.assembled(value) {
            return Ok(bytes.to_vec());
        }
        #[cfg(feature = "testing")]
        FULL_MATERIALIZATIONS.with(|count| count.set(count.get() + 1));
        let bytes = self
            .run_range(value, 0..value.byte_length, |inputs| {
                lv::materialize_attempt(value, inputs)
            })
            .await?;
        self.keep_assembled(value, &bytes);
        Ok(bytes)
    }

    /// `value`'s bytes as a read here assembled them, if they are still
    /// kept ([`State::values`]).
    fn assembled(&self, value: &LargeValueRef) -> Option<Arc<[u8]>> {
        let mut state = self.state.lock().expect("chunk cache");
        let at = state.values.iter().position(|(kept, _)| kept == value)?;
        let entry = state.values.remove(at).expect("found");
        let bytes = entry.1.clone();
        state.values.push_back(entry);
        Some(bytes)
    }

    /// Keep `bytes`, `value`'s whole bytes (assembled here, or known to
    /// be its bytes by how it was made), for later reads of it: the oldest
    /// kept values make room.
    pub(crate) fn keep_assembled(&self, value: &LargeValueRef, bytes: &[u8]) {
        if bytes.len() > VALUES_MAX_BYTES {
            return;
        }
        let mut state = self.state.lock().expect("chunk cache");
        if state.values.iter().any(|(kept, _)| kept == value) {
            return;
        }
        while state.values.len() >= VALUES_MAX
            || state.values_bytes + bytes.len() > VALUES_MAX_BYTES
        {
            let Some((_, dropped)) = state.values.pop_front() else {
                break;
            };
            state.values_bytes -= dropped.len();
        }
        state.values_bytes += bytes.len();
        state.values.push_back((value.clone(), Arc::from(bytes)));
    }
}

impl State {
    /// The nodes reads want that no fetch is out for, now out. Those
    /// already out stay wanted: they are answered when theirs lands.
    fn take_wanted(&mut self) -> Vec<ChunkRequest> {
        let in_flight = &self.in_flight;
        let (out, wanted): (BTreeSet<_>, BTreeSet<_>) = std::mem::take(&mut self.fetch)
            .into_iter()
            .partition(|request| in_flight.contains(request));
        self.fetch = out;
        self.in_flight.extend(wanted.iter().cloned());
        wanted.into_iter().collect()
    }

    /// Widen the span the next pull of `root`'s tree asks for.
    fn note_span(&mut self, root: [u8; 32], span: std::ops::Range<u64>) {
        self.spans
            .entry(root)
            .and_modify(|held| *held = held.start.min(span.start)..held.end.max(span.end))
            .or_insert(span);
    }

    fn evict(&mut self) {
        let Some(budget) = self.budget else {
            return;
        };
        if self.epochs.len() > CACHE_EPOCHS {
            let mut victims: Vec<(i64, u64)> = self
                .epochs
                .iter()
                .filter(|(_, epoch)| !epoch.pinned)
                .map(|(id, epoch)| (*id, epoch.used))
                .collect();
            victims.sort_by_key(|(_, used)| *used);
            let excess = self.epochs.len() - CACHE_EPOCHS * 3 / 4;
            for (id, _) in victims.into_iter().take(excess) {
                self.epochs.remove(&id);
            }
        }
        if self.bytes <= budget {
            return;
        }
        let mut victims: Vec<([u8; 32], u64, usize)> = self
            .nodes
            .iter()
            .filter(|(_, node)| !node.pinned && !node.held)
            .map(|(hash, node)| (*hash, node.used, node.bytes.len()))
            .collect();
        victims.sort_by_key(|(_, used, _)| *used);
        for (hash, _, len) in victims {
            if self.bytes <= budget * 3 / 4 {
                break;
            }
            self.nodes.remove(&hash);
            self.bytes -= len;
        }
    }
}

/// Store a prepared value's new nodes and cache them. A replica (`replica`)
/// also marks them unpushed, for its next upload.
pub(crate) async fn store<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    prepared: &lv::PreparedLargeValue,
    replica: bool,
) -> Result<(), Error> {
    for chunk in &prepared.staged_chunks {
        store_chunk(conn, chunks, true, chunk).await?;
        if replica {
            mark_unpushed(conn, &chunk.node_ref.object_hash).await?;
        }
    }
    record_base(conn, &prepared.value_ref).await
}

/// Record `value`'s base descriptor on its root as built or validated here.
async fn record_base<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    value: &LargeValueRef,
) -> Result<(), Error> {
    let base = lv::tail_base_descriptor(value).map_err(corrupt)?;
    let encoded = lv::encode_large_value_ref(&base).map_err(corrupt)?;
    (async {
        let mut statement = conn.prepare(
            "INSERT INTO _jazz_lv_root (root, base) VALUES (?1, ?2) \
         ON CONFLICT (root) DO UPDATE SET base = excluded.base",
            true,
        )?;
        {
            statement
                .execute(crate::storage::params![
                    value.root.object_hash.as_bytes().as_slice(),
                    encoded
                ])
                .await
        }
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// The epochs over `value`'s root and base (`encoded_base`): `(id,
/// edits, count)`, oldest first.
async fn epochs_over<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    value: &LargeValueRef,
    encoded_base: &[u8],
) -> Result<Vec<(i64, Vec<u8>, i64)>, Error> {
    let root = value.root.object_hash.as_bytes().as_slice();
    (async {
        let mut statement = conn.prepare(
            "SELECT id, edits, count FROM _jazz_lv_epoch WHERE root = ?1 AND base = ?2 ORDER BY id",
            true,
        )?;
        {
            statement
                .query_map(crate::storage::params![root, encoded_base], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)
}

/// Every cell this store holds `value` as, read only: one per epoch over
/// its tree whose edits begin with its tail. Cells compare by identity
/// (SPEC 19.5), so a row holds a value it is keyed or joined on as one of
/// these, and no other value is among them: each names `value` itself
/// (`INV-CONTENT-2`). Empty when no epoch here names it.
pub(crate) async fn cells_of<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    value: &LargeValueRef,
) -> Result<Vec<i64>, Error> {
    let base = lv::tail_base_descriptor(value).map_err(corrupt)?;
    let encoded_base = lv::encode_large_value_ref(&base).map_err(corrupt)?;
    let n = value.edit_tail.len();
    let edits = epoch::encode_edits(
        value.kind,
        base.byte_length,
        base.utf16_length,
        &value.edit_tail,
    )
    .map_err(corrupt)?;
    Ok(epochs_over(conn, value, &encoded_base)
        .await?
        .into_iter()
        .filter(|(_, held, _)| held.starts_with(&edits))
        .map(|(id, ..)| id * SPAN + n as i64)
        .collect())
}

/// The chunked cell of `value`, whose tail fits one epoch: the epoch over
/// its tree whose edits start with its tail, else one whose edits its tail
/// extends (appended to), else a new epoch. An epoch only grows, so every
/// cell already naming one keeps its value.
pub(crate) async fn intern<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    value: &LargeValueRef,
) -> Result<i64, Error> {
    let base = lv::tail_base_descriptor(value).map_err(corrupt)?;
    let encoded_base = lv::encode_large_value_ref(&base).map_err(corrupt)?;
    let n = value.edit_tail.len();
    let edits = epoch::encode_edits(
        value.kind,
        base.byte_length,
        base.utf16_length,
        &value.edit_tail,
    )
    .map_err(corrupt)?;
    if n > epoch::EPOCH_MAX_EDITS || edits.len() > epoch::EPOCH_EDIT_BYTES {
        return Err(Error::new(
            ErrorCode::Storage,
            "large value: an edit tail outgrew its epoch without consolidating",
        ));
    }
    let root = value.root.object_hash.as_bytes().as_slice();
    let candidates = epochs_over(conn, value, &encoded_base).await?;
    let mut extend: Option<(i64, i64)> = None;
    for (id, held, count) in &candidates {
        // Edits are self-delimiting and concatenated, so a byte prefix of
        // whole edits is a prefix of edits.
        if held.starts_with(&edits) {
            return Ok(id * SPAN + n as i64);
        }
        if edits.starts_with(held) && extend.is_none_or(|(_, most)| *count > most) {
            extend = Some((*id, *count));
        }
    }
    let id = match extend {
        Some((id, _)) => {
            (async {
                let mut statement = conn.prepare(
                    "UPDATE _jazz_lv_epoch SET edits = ?2, count = ?3 WHERE id = ?1",
                    true,
                )?;
                statement
                    .execute(crate::storage::params![id, edits, n as i64])
                    .await
            })
            .await
            .map_err(storage)?;
            id
        }
        None => {
            (async {
                let mut statement = conn.prepare(
                    "INSERT INTO _jazz_lv_epoch (root, base, edits, count) VALUES (?1, ?2, ?3, ?4)",
                    true,
                )?;
                {
                    statement
                        .execute(crate::storage::params![root, encoded_base, edits, n as i64])
                        .await
                }
            })
            .await
            .map_err(storage)?;
            conn.last_insert_rowid().await.map_err(storage)?
        }
    };
    chunks.put_epoch(id, &base, &edits, n);
    Ok(id * SPAN + n as i64)
}

pub(crate) async fn mark_unpushed<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hash: &lv::ContentHash,
) -> Result<(), Error> {
    (async {
        let mut statement = conn.prepare(
            "INSERT OR IGNORE INTO _jazz_lv_unpushed (hash) VALUES (?1)",
            true,
        )?;
        statement.execute([hash.as_bytes().as_slice()]).await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// Store one node, caching it pinned when `cache` says so. A new branch
/// records an edge to each child, whether or not the child is stored yet;
/// a new leaf is queued for the chunk store, if there is one.
/// The caller verified `chunk` against its hash (or produced it).
async fn store_chunk<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    cache: bool,
    chunk: &lv::StagedChunk,
) -> Result<(), Error> {
    let hash = chunk.node_ref.object_hash.0;
    let inserted = (async {
        let mut insert = conn.prepare(
            "INSERT INTO _jazz_lv_node (hash, bytes) VALUES (?1, ?2) \
             ON CONFLICT (hash) DO NOTHING",
            true,
        )?;
        insert
            .execute(crate::storage::params![hash.as_slice(), chunk.encoded])
            .await
    })
    .await
    .map_err(storage)?;
    if cache {
        chunks.put(
            &ChunkRequest { object_hash: hash },
            Bytes::from(chunk.encoded.clone()),
        );
    }
    if inserted == 0 {
        return Ok(());
    }
    let node = lv::decode_node_untyped_verified(&chunk.encoded).map_err(corrupt)?;
    if let ChunkNode::Branch { children, .. } = node {
        let mut edge = conn
            .prepare(
                "INSERT OR IGNORE INTO _jazz_lv_edge (child, parent) VALUES (?1, ?2)",
                true,
            )
            .map_err(storage)?;
        for child in children {
            edge.execute([
                child.node_ref.object_hash.as_bytes().as_slice(),
                hash.as_slice(),
            ])
            .await
            .map_err(storage)?;
        }
    } else if chunks.offload_store().is_some() {
        // Stored again after it was reclaimed: the chunk store keeps it.
        (async {
            let mut statement =
                conn.prepare("DELETE FROM _jazz_lv_offload_delete WHERE hash = ?1", true)?;
            statement.execute([hash.as_slice()]).await?;
            let mut statement = conn.prepare(
                "INSERT OR IGNORE INTO _jazz_lv_offload (hash, state) VALUES (?1, 0)",
                true,
            )?;
            statement.execute([hash.as_slice()]).await
        })
        .await
        .map_err(storage)?;
    }
    Ok(())
}

/// Open a local streaming upload's lease. Until [`end_upload`] or
/// [`expire_uploads`], every node staged under `id` is held from
/// reclamation, so the row that will reference the finished value never
/// races the reclaimer.
pub(crate) async fn begin_upload<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    id: &[u8; 32],
    now: i64,
) -> Result<(), Error> {
    conn.execute(
        "INSERT INTO _jazz_lv_upload (id, touched) VALUES (?1, ?2)",
        crate::storage::params![id.as_slice(), now],
    )
    .await
    .map_err(storage)?;
    Ok(())
}

/// Renew `id`'s lease; false once it was ended or expired.
pub(crate) async fn touch_upload<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    id: &[u8; 32],
    now: i64,
) -> Result<bool, Error> {
    let renewed = (async {
        let mut statement = conn.prepare(
            "UPDATE _jazz_lv_upload SET touched = ?2 WHERE id = ?1",
            true,
        )?;
        statement
            .execute(crate::storage::params![id.as_slice(), now])
            .await
    })
    .await
    .map_err(storage)?;
    Ok(renewed > 0)
}

/// Store the nodes an upload finalized, held by its lease. Outside a
/// transaction the nodes commit at once and a file store reads them back
/// from the file, so they are not cached; an in-memory store (whose cache
/// is its only readable copy) or an open transaction caches them pinned.
pub(crate) async fn stage_upload<Driver: SqlConnection + Send>(
    conn: &crate::storage::Storage<Driver>,
    chunks: &Chunks,
    id: &[u8; 32],
    staged: &[lv::StagedChunk],
    replica: bool,
) -> Result<(), Error> {
    let cache = !conn.is_autocommit() || chunks.in_memory();
    conn.scope("jazz_lv_upload", async |conn| {
        (async {
            for chunk in staged.iter() {
                (async {
                    {
                        store_chunk(conn, chunks, cache, chunk).await?;
                        if replica {
                            mark_unpushed(conn, &chunk.node_ref.object_hash).await?;
                        }
                        (async {
                            let mut statement = conn.prepare(
                "INSERT OR IGNORE INTO _jazz_lv_upload_node (id, hash) VALUES (?1, ?2)", true)?;
                            {
                                statement
                                    .execute([
                                        id.as_slice(),
                                        chunk.node_ref.object_hash.as_bytes().as_slice(),
                                    ])
                                    .await
                            }
                        })
                        .await
                        .map_err(storage)?;
                        Ok::<(), Error>(())
                    }
                })
                .await?;
            }
            Ok(())
        })
        .await
    })
    .await
}

/// Record the finished value's tail-free base, so binding it trusts it.
pub(crate) async fn finish_upload<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    value: &LargeValueRef,
) -> Result<(), Error> {
    record_base(conn, value).await
}

/// Drop `id`'s lease. Its nodes are queued for reclamation, which keeps
/// whatever a committed row now references.
pub(crate) async fn end_upload<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    id: &[u8; 32],
) -> Result<(), Error> {
    (async {
        let _ = (async {
            let _ = conn
                .execute(
                    "INSERT OR IGNORE INTO _jazz_lv_reclaim (root) \
         SELECT hash FROM _jazz_lv_upload_node WHERE id = ?1",
                    [id.as_slice()],
                )
                .await?;
            {
                conn.execute(
                    "DELETE FROM _jazz_lv_upload_node WHERE id = ?1",
                    [id.as_slice()],
                )
                .await
            }
        })
        .await?;
        conn.execute("DELETE FROM _jazz_lv_upload WHERE id = ?1", [id.as_slice()])
            .await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// End every upload not touched since `before` (ms); returns how many.
pub(crate) async fn expire_uploads<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    before: i64,
) -> Result<usize, Error> {
    let ids: Vec<Vec<u8>> = (async {
        let mut statement =
            conn.prepare("SELECT id FROM _jazz_lv_upload WHERE touched <= ?1", false)?;
        {
            statement
                .query_map([before], |row| row.get(0))
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)?;
    for id in &ids {
        let id: [u8; 32] = id
            .as_slice()
            .try_into()
            .map_err(|_| Error::new(ErrorCode::Storage, "large value: malformed upload id"))?;
        end_upload(conn, &id).await?;
    }
    Ok(ids.len())
}

/// One stored node's encoded bytes (empty once they moved to the chunk
/// store).
pub(crate) async fn node<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hash: &[u8; 32],
) -> Result<Option<Vec<u8>>, Error> {
    (async {
        let mut statement =
            conn.prepare("SELECT bytes FROM _jazz_lv_node WHERE hash = ?1", true)?;
        {
            statement
                .query_row([hash.as_slice()], |r| r.get(0))
                .await
                .optional()
        }
    })
    .await
    .map_err(storage)
}

fn request_of(node_ref: &lv::NodeRef) -> ChunkRequest {
    ChunkRequest {
        object_hash: node_ref.object_hash.0,
    }
}

/// Authenticate `bytes` as the node `request` names, or fail.
fn authenticate(request: &ChunkRequest, bytes: &[u8]) -> Result<ChunkNode, Error> {
    lv::decode_node_untyped_authenticated(lv::ContentHash(request.object_hash), bytes)
        .map_err(corrupt)
}

/// A stored node's verified bytes, read from the chunk store if they moved
/// there; `None` if this store does not hold the node. A node the chunk
/// store answers only asynchronously is demand for the next fetch, and
/// fails the caller as missing.
async fn stored_bytes<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    request: &ChunkRequest,
) -> Result<Option<Vec<u8>>, Error> {
    match held_bytes(conn, chunks, request).await? {
        Held::Bytes(bytes) => Ok(Some(bytes)),
        Held::Absent => Ok(None),
        Held::Damaged(error) => Err(error),
    }
}

/// What [`held_bytes`] finds of a node.
enum Held {
    Bytes(Vec<u8>),
    Absent,
    /// See [`Local::Damaged`].
    Damaged(Error),
}

/// [`stored_bytes`], with a node whose bytes are lost or do not match
/// their hash told apart from a failure to read them.
async fn held_bytes<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    request: &ChunkRequest,
) -> Result<Held, Error> {
    let Some(bytes) = node(conn, &request.object_hash).await? else {
        return Ok(Held::Absent);
    };
    if !bytes.is_empty() {
        return Ok(Held::Bytes(bytes));
    }
    match chunks.get(request).await? {
        Local::Found(bytes) => Ok(Held::Bytes(bytes.to_vec())),
        Local::Absent => Ok(Held::Absent),
        Local::Fetching => {
            chunks.want(request);
            Err(missing())
        }
        Local::Damaged(error) => Ok(Held::Damaged(error)),
    }
}

/// The nodes of `value` to push for a commit: all but those under the
/// trees of `named` (roots of the settled version the commit names as its
/// source), which the upstream counts as the writer's (SPEC 19.4). A
/// node held by the upstream for others proves nothing, so nothing else
/// is skipped. `Err` lists the nodes this replica must fetch first.
///
/// `relayed`: the commit is a session's. Its writer pushed here every node
/// not under the version it names, which this relay may lack or hold only
/// partly: a node missing here is one the upstream has, or refuses the
/// commit for.
pub(crate) async fn to_push<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    value: &LargeValueRef,
    named: &BTreeSet<[u8; 32]>,
    relayed: bool,
) -> Result<Result<Vec<(ChunkRequest, Vec<u8>)>, Vec<ChunkRequest>>, Error> {
    let covered = named_nodes(conn, named).await?;
    let mut out = Vec::new();
    let mut absent = Vec::new();
    let mut stack = vec![request_of(&value.root)];
    let mut seen = BTreeSet::new();
    while let Some(request) = stack.pop() {
        if covered.contains(&request.object_hash) || !seen.insert(request.object_hash) {
            continue;
        }
        let bytes = match stored_bytes(conn, chunks, &request).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) if relayed => continue,
            Ok(None) => {
                absent.push(request);
                continue;
            }
            // In the chunk store: a fetch is under way.
            Err(error) if is_missing(&error) => {
                absent.push(request);
                continue;
            }
            Err(error) => return Err(error),
        };
        // Stored nodes were verified on the way in.
        if let ChunkNode::Branch { children, .. } =
            lv::decode_node_untyped_verified(&bytes).map_err(corrupt)?
        {
            stack.extend(children.iter().map(|child| request_of(&child.node_ref)));
        }
        out.push((request, bytes));
    }
    Ok(if absent.is_empty() {
        Ok(out)
    } else {
        Err(absent)
    })
}

/// The upstream accepted (or finally refused) the commit these nodes were
/// pushed for.
pub(crate) async fn mark_pushed<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hashes: &[lv::ContentHash],
) -> Result<(), Error> {
    let mut statement = conn
        .prepare("DELETE FROM _jazz_lv_unpushed WHERE hash = ?1", true)
        .map_err(storage)?;
    for hash in hashes {
        statement
            .execute([hash.as_bytes().as_slice()])
            .await
            .map_err(storage)?;
    }
    Ok(())
}

/// Store a node fetched from upstream, after authenticating it against the
/// hash this replica asked for.
pub(crate) async fn install_fetched<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    request: &ChunkRequest,
    bytes: Vec<u8>,
) -> Result<(), Error> {
    authenticate(request, &bytes)?;
    store_chunk(
        conn,
        chunks,
        true,
        &lv::StagedChunk {
            node_ref: lv::NodeRef {
                object_hash: lv::ContentHash(request.object_hash),
            },
            encoded: bytes,
        },
    )
    .await
}

/// Store a node a session (`author`) pushed ahead of its commit, held by
/// the session's receipt until `expires`.
pub(crate) async fn receive_pushed<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    request: &ChunkRequest,
    bytes: Vec<u8>,
    expires: i64,
    author: &[u8],
) -> Result<(), Error> {
    install_fetched(conn, chunks, request, bytes).await?;
    (async {
        let mut statement = conn.prepare(
            "INSERT INTO _jazz_lv_receipt (hash, author, expires) VALUES (?1, ?2, ?3) \
         ON CONFLICT (hash, author) DO UPDATE SET expires = MAX(expires, excluded.expires)",
            true,
        )?;
        {
            statement
                .execute(crate::storage::params![
                    request.object_hash.as_slice(),
                    author,
                    expires
                ])
                .await
        }
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// Drop `author`'s receipts of the pushed nodes under `root`, which its
/// commit now references: the cell holds the tree from here on. Walks only
/// nodes that still hold its receipt, so an append settles just the nodes
/// it pushed.
pub(crate) async fn settle_receipts<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    root: &lv::ContentHash,
    author: &[u8],
) -> Result<(), Error> {
    (async {
        let mut statement = conn.prepare(
            "WITH RECURSIVE pushed (hash) AS ( \
           SELECT hash FROM _jazz_lv_receipt WHERE hash = ?1 AND author = ?2 \
           UNION SELECT e.child FROM _jazz_lv_edge e JOIN pushed p ON e.parent = p.hash \
           WHERE EXISTS (SELECT 1 FROM _jazz_lv_receipt WHERE hash = e.child AND author = ?2)) \
         DELETE FROM _jazz_lv_receipt WHERE author = ?2 AND hash IN (SELECT hash FROM pushed)",
            true,
        )?;
        {
            statement
                .execute(crate::storage::params![root.as_bytes().as_slice(), author])
                .await
        }
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// Whether a receipt expired by `now`. Servers ask every tick: a cached
/// probe.
pub(crate) async fn receipts_expired<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    now: i64,
) -> Result<bool, Error> {
    conn.cached_row(
        "SELECT EXISTS (SELECT 1 FROM _jazz_lv_receipt WHERE expires <= ?1)",
        [now],
        |r| r.get(0),
    )
    .await
    .map_err(storage)
}

/// Drop receipts that expired by `now`; their nodes are reclaimed unless a
/// commit referenced them meanwhile.
pub(crate) async fn expire_receipts<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    now: i64,
) -> Result<(), Error> {
    (async {
        let mut statement = conn.prepare(
            "INSERT OR IGNORE INTO _jazz_lv_reclaim (root) \
         SELECT hash FROM _jazz_lv_receipt WHERE expires <= ?1",
            true,
        )?;
        statement.execute([now]).await?;
        let mut statement =
            conn.prepare("DELETE FROM _jazz_lv_receipt WHERE expires <= ?1", true)?;
        statement.execute([now]).await
    })
    .await
    .map_err(storage)?;
    Ok(())
}

struct Stored<
    'a,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    conn: &'a Storage<Driver>,
    chunks: &'a Chunks,
    /// A node is only in the chunk store, which answers asynchronously.
    fetching: std::cell::Cell<bool>,
}

impl<Driver: SqlConnection + Send> lv::chunks::ChunkProvider for Stored<'_, Driver> {
    fn get(
        &self,
        request: ChunkRequest,
    ) -> lv::chunks::ChunkFuture<'_, Result<Bytes, lv::chunks::ChunkError>> {
        Box::pin(async move {
            match stored_bytes(self.conn, self.chunks, &request).await {
                Ok(Some(bytes)) => {
                    lv::record_finalize_validation_bytes(bytes.len());
                    Ok(Bytes::from(bytes))
                }
                Ok(None) => Err(lv::chunks::ChunkError::Unavailable),
                Err(error) if is_missing(&error) => {
                    self.fetching.set(true);
                    Err(lv::chunks::ChunkError::Unavailable)
                }
                Err(error) => Err(lv::chunks::ChunkError::Backend(error.to_string())),
            }
        })
    }
}

/// Admit an uploaded descriptor: its tree must be complete here and honest
/// (structure, metrics, logical hash and content), and its edit tail must
/// replay against it. A root validated once is trusted afterwards, so an
/// append re-checks only its tail.
pub(crate) async fn admit<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    value: &LargeValueRef,
) -> Result<(), Error> {
    let rejected = |what: String| Error::new(ErrorCode::WriteRejected, what);
    let base = lv::tail_base_descriptor(value).map_err(|e| rejected(e.to_string()))?;
    let encoded = lv::encode_large_value_ref(&base).map_err(corrupt)?;
    let known: Option<Option<Vec<u8>>> = (async {
        let mut statement = conn.prepare("SELECT base FROM _jazz_lv_root WHERE root = ?1", true)?;
        {
            statement
                .query_row([value.root.object_hash.as_bytes().as_slice()], |r| r.get(0))
                .await
                .optional()
        }
    })
    .await
    .map_err(storage)?;
    match known.flatten() {
        Some(known) if known == encoded => {}
        Some(_) => {
            return Err(rejected(
                "the descriptor disagrees with its stored tree".into(),
            ));
        }
        None => {
            let stored = Stored {
                conn,
                chunks,
                fetching: std::cell::Cell::new(false),
            };
            let visited = lv::visit_reachable_chunks(&base, &stored, |_| {}).await;
            if stored.fetching.get() {
                return Err(missing());
            }
            visited.map_err(|e| rejected(format!("large value: {e}")))?;
            let mut validator =
                lv::LogicalValueValidator::new(&base).map_err(|e| rejected(e.to_string()))?;
            // A bytes value has no content rule beyond its tree, which the
            // walk above proved node by node (object hash, logical hash,
            // metrics); reading it back again would feed nothing.
            let mut offset = if validator.reads_bytes() {
                0
            } else {
                base.byte_length
            };
            while offset < base.byte_length {
                let end = (offset + WINDOW).min(base.byte_length);
                let window = chunks
                    .run_reading(
                        |inputs| lv::byte_range_attempt(&base, offset..end, inputs),
                        lv::record_finalize_validation_bytes,
                    )
                    .await?;
                validator
                    .push(&window)
                    .map_err(|e| rejected(e.to_string()))?;
                offset = end;
            }
            validator
                .finish(&base)
                .map_err(|e| rejected(e.to_string()))?;
            record_base(conn, &base).await?;
        }
    }
    if !value.edit_tail.is_empty() {
        // A tail extending one already replayed here replays only its
        // further edits: an editor's write adds one edit to the value it
        // read, which this store admitted or derived.
        let from = chunks.validated_prefix(value);
        chunks
            .run_reading(
                |inputs| lv::validate_edit_tail_from_attempt(value, from, inputs),
                lv::record_finalize_validation_bytes,
            )
            .await?;
        chunks.note_validated_tail(value);
    }
    Ok(())
}

/// Whether the root `value` names is stored here.
pub(crate) async fn root_is_local<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    value: &LargeValueRef,
) -> Result<bool, Error> {
    conn.cached_row(
        "SELECT EXISTS (SELECT 1 FROM _jazz_lv_node WHERE hash = ?1)",
        [value.root.object_hash.as_bytes().as_slice()],
        |r| r.get(0),
    )
    .await
    .map_err(storage)
}

/// What a session writing through sync proves it holds (SPEC 19.4): the
/// nodes it pushed under its receipts, and the trees of row versions it
/// may read that its commit names (the version its deltas extend, the
/// settled version its pushes assumed).
pub(crate) struct Possession {
    /// The session's receipt author.
    pub(crate) author: Vec<u8>,
    /// Whether the session is checked: a trusted link is not.
    pub(crate) checked: bool,
    /// The roots of those readable versions' chunked values.
    pub(crate) roots: BTreeSet<[u8; 32]>,
    /// Roots this commit's cells proved through receipts. Their receipts
    /// settle once the whole commit applies, so a later cell of the same
    /// commit sharing nodes with an earlier one is proved by them too.
    pub(crate) settle: std::cell::RefCell<Vec<lv::ContentHash>>,
}

/// Whether `possession` covers `value`'s tree: every node is in a named
/// readable version's tree, or pushed under the session's receipt with
/// its children covered in turn. A node held here for anyone else proves
/// nothing, so naming a hash never reads another row's content.
pub(crate) async fn possessed<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    value: &LargeValueRef,
    possession: &Possession,
) -> Result<bool, Error> {
    let root = *value.root.object_hash.as_bytes();
    if !possession.checked || possession.roots.contains(&root) {
        return Ok(true);
    }
    // The named trees' nodes, walked down their stored edges once needed.
    let mut named: Option<std::collections::HashSet<[u8; 32]>> = None;
    let mut stack = vec![root];
    let mut seen = BTreeSet::new();
    while let Some(hash) = stack.pop() {
        if !seen.insert(hash) {
            continue;
        }
        let named = match &mut named {
            Some(named) => named,
            None => named.insert(named_nodes(conn, &possession.roots).await?),
        };
        if named.contains(&hash) {
            continue;
        }
        let receipt: bool = conn
            .cached_row(
                "SELECT EXISTS (SELECT 1 FROM _jazz_lv_receipt WHERE hash = ?1 AND author = ?2)",
                crate::storage::params![hash.as_slice(), possession.author],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        if !receipt {
            return Ok(false);
        }
        let request = ChunkRequest { object_hash: hash };
        let Some(bytes) = stored_bytes(conn, chunks, &request).await? else {
            return Ok(false);
        };
        if let ChunkNode::Branch { children, .. } =
            lv::decode_node_untyped_verified(&bytes).map_err(corrupt)?
        {
            stack.extend(children.iter().map(|child| child.node_ref.object_hash.0));
        }
    }
    Ok(true)
}

/// The row version a replica's pulls of a root's nodes cite.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Via {
    pub table: String,
    pub id: [u8; 16],
    pub key: Vec<u8>,
    /// The version's position here (as `Image::at`).
    pub at: crate::db::sync::Pos,
}

/// Record that `root` arrived in `via`, the version later pulls of its
/// nodes cite.
pub(crate) async fn record_via<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    root: &[u8; 32],
    via: &Via,
) -> Result<(), Error> {
    (async {
        let mut statement = conn.prepare(
            "INSERT OR REPLACE INTO _jazz_lv_via (root, tbl, id, key, t) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
            true,
        )?;
        {
            statement
                .execute(crate::storage::params![
                    root.as_slice(),
                    via.table,
                    via.id.as_slice(),
                    via.key,
                    via.at.t()
                ])
                .await
        }
    })
    .await
    .map_err(storage)?;
    Ok(())
}

/// Parents an upward walk visits before it gives up on the edges and
/// walks the tree down from its root instead.
const UPWARD_WALK: usize = 4096;

/// The received root `hash` hangs under, with the version that names it:
/// walks up the stored edges (a replica learns a node's hash only from a
/// stored parent or a descriptor).
pub(crate) async fn via_of<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hash: &[u8; 32],
) -> Result<Option<([u8; 32], Via)>, Error> {
    let mut via = conn
        .prepare(
            "SELECT tbl, id, key, t FROM _jazz_lv_via WHERE root = ?1",
            true,
        )
        .map_err(storage)?;
    let mut parents = conn
        .prepare("SELECT parent FROM _jazz_lv_edge WHERE child = ?1", true)
        .map_err(storage)?;
    let mut stack = vec![*hash];
    let mut seen = BTreeSet::new();
    while let Some(hash) = stack.pop() {
        if !seen.insert(hash) || seen.len() > UPWARD_WALK {
            continue;
        }
        let found = via
            .query_row([hash.as_slice()], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Vec<u8>>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            })
            .await
            .optional()
            .map_err(storage)?;
        if let Some((table, id, key, t)) = found
            && let Ok(id) = <[u8; 16]>::try_from(id.as_slice())
        {
            return Ok(Some((
                hash,
                Via {
                    table,
                    id,
                    key,
                    at: crate::db::sync::Pos::from_t(t),
                },
            )));
        }
        let found: Vec<Vec<u8>> = (async {
            let rows = parents.query_map([hash.as_slice()], |r| r.get(0)).await?;
            rows.collect().await
        })
        .await
        .map_err(storage)?;
        stack.extend(
            found
                .iter()
                .filter_map(|p| <[u8; 32]>::try_from(p.as_slice()).ok()),
        );
    }
    Ok(None)
}

/// Whether `hash` is a node of `root`'s tree: walked up the stored edges,
/// or down from the root once the walk up spreads too far (a node many
/// trees share). `down` caches the walk down.
async fn under<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    root: &[u8; 32],
    hash: &[u8; 32],
    down: &mut Option<std::collections::HashSet<[u8; 32]>>,
) -> Result<bool, Error> {
    if let Some(down) = down {
        return Ok(down.contains(hash));
    }
    let mut parents = conn
        .prepare("SELECT parent FROM _jazz_lv_edge WHERE child = ?1", true)
        .map_err(storage)?;
    let mut stack = vec![*hash];
    let mut seen = BTreeSet::new();
    while let Some(hash) = stack.pop() {
        if hash == *root {
            return Ok(true);
        }
        if !seen.insert(hash) {
            continue;
        }
        if seen.len() > UPWARD_WALK {
            let nodes = named_nodes(conn, &BTreeSet::from([*root])).await?;
            let found = nodes.contains(&hash);
            *down = Some(nodes);
            return Ok(found);
        }
        let found: Vec<Vec<u8>> = (async {
            let rows = parents.query_map([hash.as_slice()], |r| r.get(0)).await?;
            rows.collect().await
        })
        .await
        .map_err(storage)?;
        stack.extend(
            found
                .iter()
                .filter_map(|p| <[u8; 32]>::try_from(p.as_slice()).ok()),
        );
    }
    Ok(false)
}

/// What a pull is answered with: the nodes found, the wanted nodes not
/// under the cited tree, the wanted nodes under it this store lacks, the
/// wanted nodes left for a later answer once `budget` ran out, and the
/// nodes it would send whose bytes this store has lost or holds damaged
/// (see [`Local::Damaged`]), with why.
pub(crate) type Pulled = (
    Vec<([u8; 32], Vec<u8>)>,
    Vec<[u8; 32]>,
    Vec<[u8; 32]>,
    Vec<[u8; 32]>,
    Vec<([u8; 32], Error)>,
);

/// Answer a pull of `root`'s tree (a version the reader may read): the
/// nodes of `wanted` under it and, for `span` (base-tree bytes), every
/// node on the paths covering those bytes beneath a wanted one, parents
/// first, until `budget` bytes (see [`Pulled`]). Nodes in `sent` (already
/// in this answer) are not sent again; at least one wanted node is
/// answered whatever the budget, so a pull always progresses. A node the
/// chunk store answers only asynchronously fails the pull as missing; it
/// is answered again once fetched. A node whose bytes are lost or damaged
/// is not sent, and neither is what lies beneath it.
pub(crate) async fn pulled<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    root: &[u8; 32],
    wanted: &[[u8; 32]],
    span: Option<std::ops::Range<u64>>,
    budget: usize,
    sent: &mut std::collections::HashSet<[u8; 32]>,
) -> Result<Pulled, Error> {
    let wanted_set: BTreeSet<[u8; 32]> = wanted.iter().copied().collect();
    let mut out = Vec::new();
    let mut damaged = Vec::new();
    let mut size = 0;
    if let Some(span) = span.filter(|span| !span.is_empty()) {
        // Walk down through the bytes the read needs, sending what lies
        // beneath a wanted node: the replica holds what is above it.
        let mut stack = vec![(*root, 0u64, wanted_set.contains(root))];
        while let Some((hash, offset, send)) = stack.pop() {
            if size >= budget {
                break;
            }
            let Some(raw) = node(conn, &hash).await? else {
                continue;
            };
            let bytes = if send {
                match held_bytes(conn, chunks, &ChunkRequest { object_hash: hash }).await? {
                    Held::Bytes(bytes) => bytes,
                    Held::Absent => continue,
                    Held::Damaged(error) => {
                        damaged.push((hash, error));
                        continue;
                    }
                }
            } else {
                raw
            };
            // An offloaded leaf's bytes are elsewhere: it has no children.
            let node = if bytes.is_empty() {
                None
            } else {
                match lv::decode_node_untyped_verified(&bytes) {
                    Ok(node) => Some(node),
                    Err(error) => {
                        if send {
                            damaged.push((hash, corrupt(error)));
                        }
                        continue;
                    }
                }
            };
            if let Some(ChunkNode::Branch { children, .. }) = node {
                let mut at = offset;
                let mut next = Vec::new();
                for child in children {
                    let end = at.saturating_add(child.metrics.byte_length);
                    if at < span.end && span.start < end {
                        let child = child.node_ref.object_hash.0;
                        next.push((child, at, send || wanted_set.contains(&child)));
                    }
                    at = end;
                }
                stack.extend(next.into_iter().rev());
            }
            if send && sent.insert(hash) {
                size += bytes.len();
                out.push((hash, bytes));
            }
        }
    }
    let mut down = None;
    let mut foreign = Vec::new();
    let mut absent = Vec::new();
    let mut rest = Vec::new();
    for hash in wanted {
        if sent.contains(hash) {
            continue;
        }
        if size >= budget && !out.is_empty() {
            rest.push(*hash);
            continue;
        }
        if !under(conn, root, hash, &mut down).await? {
            foreign.push(*hash);
            continue;
        }
        if damaged.iter().any(|(node, _)| node == hash) {
            continue;
        }
        match held_bytes(conn, chunks, &ChunkRequest { object_hash: *hash }).await? {
            Held::Bytes(bytes) => {
                sent.insert(*hash);
                size += bytes.len();
                out.push((*hash, bytes));
            }
            Held::Absent => absent.push(*hash),
            Held::Damaged(error) => damaged.push((*hash, error)),
        }
    }
    Ok((out, foreign, absent, rest, damaged))
}

/// The largest leaf the chunker cuts (SPEC 19.2).
pub(crate) const LEAF_MAX_BYTES: u64 = 256 << 10;

/// What to name in the next pull of a tree ([`absent_in`]).
pub(crate) struct Absent {
    pub(crate) nodes: Vec<[u8; 32]>,
    /// How many of the tree's bytes they bring.
    pub(crate) size: u64,
    /// The part of the tree that holds after its answer, but for what the
    /// encoding of its nodes left no room for.
    pub(crate) covers: std::ops::Range<u64>,
}

/// The nodes of `root`'s tree absent here that cover `span` (base-tree
/// bytes), in the order [`pulled`] sends them, as many as bring `budget`
/// bytes of the `most` one answer holds. Nodes `skip` accepts, by hash and
/// where they start, are left out.
/// Only branches are read: this runs for every answer of a large value.
pub(crate) async fn absent_in<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    root: &[u8; 32],
    span: std::ops::Range<u64>,
    (budget, most): (u64, u64),
    skip: impl Fn(&[u8; 32], u64) -> bool,
) -> Result<Absent, Error> {
    let mut nodes = Vec::new();
    let mut size = 0;
    let mut covers = span.start..span.start;
    let mut stack = vec![(*root, 0, span.end)];
    while let Some((hash, start, end)) = stack.pop() {
        if size >= budget {
            break;
        }
        let Some(bytes) = node(conn, &hash).await? else {
            let from = start.max(span.start);
            if !skip(&hash, from) {
                if nodes.is_empty() {
                    covers.start = from;
                }
                nodes.push(hash);
                // A leaf comes whole; of a branch, what the span covers, as
                // far as one answer goes.
                let brings = if end - start <= LEAF_MAX_BYTES {
                    end - start
                } else {
                    (end.min(span.end) - from).min(most - size)
                };
                size += brings;
                covers.end = end.min(from + brings);
            }
            continue;
        };
        let Ok(ChunkNode::Branch { children, .. }) = lv::decode_node_untyped_verified(&bytes)
        else {
            continue;
        };
        let held = held_children(conn, &hash).await?;
        let mut at = start;
        let first = stack.len();
        for child in children {
            let next = at.saturating_add(child.metrics.byte_length);
            let hash = child.node_ref.object_hash.0;
            let held_leaf = held.get(&hash) == Some(&false);
            if at < span.end && span.start < next && !held_leaf {
                stack.push((hash, at, next));
            }
            at = next;
        }
        stack[first..].reverse();
    }
    Ok(Absent {
        nodes,
        size,
        covers,
    })
}

/// The children of `parent` this store holds, and whether each is a branch.
async fn held_children<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    parent: &[u8; 32],
) -> Result<HashMap<[u8; 32], bool>, Error> {
    let rows: Vec<(Vec<u8>, bool)> = (async {
        let mut children = conn.prepare(
            "SELECT edge.child, EXISTS (SELECT 1 FROM _jazz_lv_edge WHERE parent = edge.child) \
             FROM _jazz_lv_edge edge JOIN _jazz_lv_node node ON node.hash = edge.child \
             WHERE edge.parent = ?1",
            true,
        )?;
        let rows = children
            .query_map([parent.as_slice()], |r| Ok((r.get(0)?, r.get(1)?)))
            .await?;
        rows.collect().await
    })
    .await
    .map_err(storage)?;
    Ok(rows
        .into_iter()
        .filter_map(|(child, branch)| Some((child.try_into().ok()?, branch)))
        .collect())
}

/// Whether this store holds the node `hash`.
pub(crate) async fn has_node<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hash: &[u8; 32],
) -> Result<bool, Error> {
    conn.cached_row(
        "SELECT EXISTS (SELECT 1 FROM _jazz_lv_node WHERE hash = ?1)",
        [hash.as_slice()],
        |r| r.get(0),
    )
    .await
    .map_err(storage)
}

/// Whether a parent this store holds names `hash`: a node a range pull
/// sent beneath one this replica asked for.
pub(crate) async fn has_parent<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    hash: &[u8; 32],
) -> Result<bool, Error> {
    conn.cached_row(
        "SELECT EXISTS (SELECT 1 FROM _jazz_lv_edge WHERE child = ?1)",
        [hash.as_slice()],
        |r| r.get(0),
    )
    .await
    .map_err(storage)
}

/// Every node under `roots` this store knows of, through its edges.
async fn named_nodes<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    roots: &BTreeSet<[u8; 32]>,
) -> Result<std::collections::HashSet<[u8; 32]>, Error> {
    let mut out = std::collections::HashSet::new();
    let mut stack: Vec<[u8; 32]> = roots.iter().copied().collect();
    let mut children = conn
        .prepare("SELECT child FROM _jazz_lv_edge WHERE parent = ?1", true)
        .map_err(storage)?;
    while let Some(hash) = stack.pop() {
        if !out.insert(hash) {
            continue;
        }
        let found: Vec<Vec<u8>> = (async {
            let rows = children.query_map([hash.as_slice()], |r| r.get(0)).await?;
            rows.collect().await
        })
        .await
        .map_err(storage)?;
        for child in found {
            if let Ok(child) = <[u8; 32]>::try_from(child.as_slice()) {
                stack.push(child);
            }
        }
    }
    Ok(out)
}

/// Whether nodes wait in the reclaim queue.
pub(crate) async fn reclaim_queued<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<bool, Error> {
    conn.cached_row("SELECT EXISTS (SELECT 1 FROM _jazz_lv_reclaim)", [], |r| {
        r.get(0)
    })
    .await
    .map_err(storage)
}

/// Whether a [`reclaim`] pass has anything to do: an epoch no cell names
/// yet (it frees its root), or a root queued for reclaiming. One statement,
/// outside any transaction, where the pass itself opens one and runs
/// several: on a Durable Object every statement and transaction crosses
/// into the host.
pub(crate) async fn reclaim_pending(conn: &Storage<impl SqlConnection>) -> Result<bool, Error> {
    conn.cached_row(
        "SELECT EXISTS (SELECT 1 FROM _jazz_lv_reclaim) \
         OR EXISTS (SELECT 1 FROM _jazz_lv_epoch WHERE refs <= 0)",
        [],
        |r| r.get(0),
    )
    .await
    .map_err(storage)
}

/// [`reclaim_unnamed`] where no commit is yet to settle.
#[cfg(test)]
pub(crate) async fn reclaim<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    budget: usize,
) -> Result<usize, Error> {
    reclaim_unnamed(conn, chunks, budget, |_| false).await
}

/// Trees a settled commit no longer needs sent: reclaimed unless a cell
/// or another tree holds them.
pub(crate) async fn release<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    roots: &[[u8; 32]],
) -> Result<(), Error> {
    for root in roots {
        conn.execute(
            "INSERT OR IGNORE INTO _jazz_lv_reclaim (root) VALUES (?1)",
            [root.as_slice()],
        )
        .await
        .map_err(storage)?;
    }
    Ok(())
}

/// Delete up to `budget` unreferenced nodes. A root is reclaimed once no
/// epoch references it, no commit yet to settle names it (`named`; it is
/// queued again as that settles) and no parent branch holds it; deleting a
/// branch releases its children, which are reclaimed in turn. Returns the
/// number of nodes deleted.
pub(crate) async fn reclaim_unnamed<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    chunks: &Chunks,
    budget: usize,
    named: impl Fn(&[u8; 32]) -> bool,
) -> Result<usize, Error> {
    // An epoch interned for a write that then stored another cell is named
    // by none: free it, releasing its root.
    (async {
        let mut statement = conn.prepare("DELETE FROM _jazz_lv_epoch WHERE refs <= 0", true)?;
        statement.execute([]).await
    })
    .await
    .map_err(storage)?;
    let mut deleted = 0;
    let mut queue: Vec<Vec<u8>> = (async {
        let mut statement = conn.prepare("SELECT root FROM _jazz_lv_reclaim LIMIT ?1", true)?;
        {
            statement
                .query_map([budget as i64], |r| r.get(0))
                .await?
                .collect::<_>()
                .await
        }
    })
    .await
    .map_err(storage)?;
    for root in &queue {
        conn.execute("DELETE FROM _jazz_lv_reclaim WHERE root = ?1", [root])
            .await
            .map_err(storage)?;
    }
    while let Some(hash) = queue.pop() {
        if deleted >= budget {
            // Leave the rest for the next pass.
            conn.execute(
                "INSERT OR IGNORE INTO _jazz_lv_reclaim (root) VALUES (?1)",
                [&hash],
            )
            .await
            .map_err(storage)?;
            continue;
        }
        let referenced: bool = conn
            .cached_row(
                "SELECT EXISTS (SELECT 1 FROM _jazz_lv_root WHERE root = ?1 \
                 AND refs > 0) \
                 OR EXISTS (SELECT 1 FROM _jazz_lv_edge WHERE child = ?1) \
                 OR EXISTS (SELECT 1 FROM _jazz_lv_receipt WHERE hash = ?1) \
                 OR EXISTS (SELECT 1 FROM _jazz_lv_upload_node WHERE hash = ?1)",
                [&hash],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        if referenced {
            continue;
        }
        let key: [u8; 32] = hash
            .as_slice()
            .try_into()
            .map_err(|_| corrupt(lv::Error::MalformedNode))?;
        if named(&key) {
            continue;
        }
        let bytes = node(conn, &key).await?;
        (async {
            let _ = conn
                .execute("DELETE FROM _jazz_lv_root WHERE root = ?1", [&hash])
                .await?;
            conn.execute("DELETE FROM _jazz_lv_via WHERE root = ?1", [&hash])
                .await
        })
        .await
        .map_err(storage)?;
        let Some(bytes) = bytes else {
            continue;
        };
        conn.execute("DELETE FROM _jazz_lv_node WHERE hash = ?1", [&hash])
            .await
            .map_err(storage)?;
        chunks.forget(&key);
        deleted += 1;
        if chunks.offload_store().is_some() {
            // A leaf whose bytes are in the chunk store, or may be (a put
            // in flight), is deleted there once this deletion commits.
            let put: bool = conn
                .cached_row(
                    "SELECT EXISTS (SELECT 1 FROM _jazz_lv_offload WHERE hash = ?1 \
                     AND state = 1)",
                    [&hash],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?;
            if bytes.is_empty() || put {
                conn.execute(
                    "INSERT OR REPLACE INTO _jazz_lv_offload_delete (hash) VALUES (?1)",
                    [&hash],
                )
                .await
                .map_err(storage)?;
            }
            conn.execute("DELETE FROM _jazz_lv_offload WHERE hash = ?1", [&hash])
                .await
                .map_err(storage)?;
            if bytes.is_empty() {
                // Only leaves are offloaded: no children to release.
                continue;
            }
        }
        let node =
            lv::decode_node_untyped_authenticated(lv::ContentHash(key), &bytes).map_err(corrupt)?;
        if let ChunkNode::Branch { children, .. } = node {
            conn.execute("DELETE FROM _jazz_lv_edge WHERE parent = ?1", [&hash])
                .await
                .map_err(storage)?;
            for child in children {
                queue.push(child.node_ref.object_hash.as_bytes().to_vec());
            }
        }
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                b'a' + (state % 26) as u8
            })
            .collect()
    }

    fn chunks() -> (crate::storage::Storage, Arc<Chunks>) {
        let conn = Storage::open_in_memory().unwrap();
        let chunks = Chunks::new(None, None, false);
        crate::options::block_on(conn.execute_batch(DDL)).unwrap();
        (conn, chunks)
    }

    /// Unit test, not black box: on an authority every stored large cell
    /// passes `admit` or is derived from one, so no public path stores a
    /// tail that was never replayed. The guard that keeps such a cell from
    /// vouching for its extension is checked here directly.
    ///
    /// ```text
    /// held (tail never replayed) ── one edit ──► next: not noted
    /// held (tail replayed)       ── one edit ──► next: noted, extensions resume after it
    /// ```
    #[test]
    fn a_derived_tail_is_noted_only_over_a_proven_one() {
        let (_conn, cache) = chunks();
        let text = text(7, 4096);
        let prepared = lv::prepare(LargeValueKind::String, &text).unwrap();
        let edit = |value: &LargeValueRef, at: u64| {
            let mut inputs = ChunkInputs::default();
            for chunk in &prepared.staged_chunks {
                inputs.install_chunk(
                    ChunkRequest {
                        object_hash: chunk.node_ref.object_hash.0,
                    },
                    chunk.encoded.clone().into(),
                );
            }
            match lv::replace_tail_attempt(value, at, 0, b"x".to_vec(), &mut inputs).unwrap() {
                lv::TailOutcome::Updated(next) => next,
                lv::TailOutcome::ConsolidationRequired(_) => panic!("the tail has room"),
            }
        };
        let held = edit(&prepared.value_ref, 10);
        let next = edit(&held, 20);
        let extended = edit(&next, 30);

        cache.note_derived_tail(&held, &next);
        assert_eq!(cache.validated_prefix(&next), 0, "held was never proven");
        assert_eq!(cache.validated_prefix(&extended), 0);

        cache.note_validated_tail(&held);
        cache.note_derived_tail(&held, &next);
        assert_eq!(cache.validated_prefix(&next), 2);
        assert_eq!(cache.validated_prefix(&extended), 2, "resumes after next");

        // An empty tail is a checked tree.
        let (_conn, fresh) = chunks();
        let first = edit(&prepared.value_ref, 10);
        fresh.note_derived_tail(&prepared.value_ref, &first);
        assert_eq!(fresh.validated_prefix(&first), 1);
    }

    /// A reopened store learns its large-capable columns from the
    /// refcount triggers, including a set a later schema added and names
    /// that need quoting, even names that read like the column list.
    #[test]
    fn stored_large_columns_reads_every_trigger_set() {
        use crate::records::ValueType;
        let (conn, _chunks) = chunks();
        let docs = "d AFTER UPDATE OF \"x\"";
        let names = ["body", "odd \"name\", ON x", "count", "late"];
        let mut table = Table::stored_only(
            docs.to_owned(),
            names[..3].iter().map(|name| name.to_string()).collect(),
        );
        for column in &mut table.columns[..2] {
            column.ty = ValueType::String;
        }
        crate::options::block_on(crate::db::execute_script(&conn, &table.ddl())).unwrap();
        let mut late = Table::stored_only(docs.to_owned(), vec![names[3].to_owned()]).columns;
        late[0].ty = ValueType::Bytes;
        for target in [docs.to_owned(), format!("{docs}__h")] {
            crate::options::block_on(
                conn.execute_batch(&format!("ALTER TABLE {} ADD COLUMN late;", quote(&target))),
            )
            .unwrap();
        }
        crate::options::block_on(crate::db::execute_script(
            &conn,
            &triggers(&table, &[&late[0]], Some("late")),
        ))
        .unwrap();
        // A table without large-capable columns has no triggers.
        let plain = Table::stored_only("plain".to_owned(), vec!["count".to_owned()]);
        crate::options::block_on(crate::db::execute_script(&conn, &plain.ddl())).unwrap();
        let expected: BTreeSet<String> = [names[0], names[1], names[3]].map(str::to_owned).into();
        let tables: BTreeSet<String> = [docs.to_owned(), "plain".to_owned()].into();
        crate::db::take_schema_reads_for_test();
        let triggers = crate::options::block_on(crate::schema_objects::triggers(&conn)).unwrap();
        assert_eq!(
            stored_large_columns(&triggers, &tables).unwrap(),
            BTreeMap::from([(docs.to_owned(), expected)])
        );
        assert_eq!(
            crate::db::take_schema_reads_for_test().len(),
            1,
            "one read of sqlite_master answers every table"
        );
    }

    fn chunked(conn: &Storage, chunks: &Chunks, kind: LargeValueKind, logical: &[u8]) -> Sql {
        let prepared = lv::prepare(kind, logical).unwrap();
        crate::options::block_on(store(conn, chunks, &prepared, false)).unwrap();
        Sql::Integer(crate::options::block_on(intern(conn, chunks, &prepared.value_ref)).unwrap())
    }

    /// Every physical form of a value: inline, chunked, and chunked as a
    /// shorter base plus an appended edit tail.
    fn forms(conn: &Storage, chunks: &Chunks, kind: LargeValueKind, logical: &[u8]) -> Vec<Sql> {
        let mut forms = vec![inline_cell(kind, logical.to_vec())];
        if !logical.is_empty() {
            forms.push(chunked(conn, chunks, kind, logical));
        }
        if logical.len() > 10 {
            let (base, tail) = logical.split_at(logical.len() - 7);
            let prepared = lv::prepare(kind, base).unwrap();
            crate::options::block_on(store(conn, chunks, &prepared, false)).unwrap();
            let lv::TailOutcome::Updated(appended) =
                lv::append_tail(&prepared.value_ref, tail.to_vec()).unwrap()
            else {
                panic!("a short append fits the tail");
            };
            forms.push(Sql::Integer(
                crate::options::block_on(intern(conn, chunks, &appended)).unwrap(),
            ));
        }
        forms
    }

    /// Queries compare chunked cells by identity (SPEC 19.5): every form
    /// of a value reads back as it, a tree built twice from the same bytes
    /// is one cell, and a base plus an edit tail is a different cell.
    #[test]
    fn cells_of_one_value_are_one_cell_only_when_tail_free() {
        let (conn, chunks) = chunks();
        let big = text(1, 200 * 1024);
        for kind in [LargeValueKind::String, LargeValueKind::Bytes] {
            let cells = forms(&conn, &chunks, kind, &big);
            for cell in &cells {
                assert_eq!(
                    crate::options::block_on(chunks.materialize(cell.as_ref())).unwrap(),
                    big,
                    "{kind:?}"
                );
            }
            let [_, built, appended] = cells.as_slice() else {
                panic!("three forms");
            };
            assert_eq!(*built, chunked(&conn, &chunks, kind, &big), "{kind:?}");
            assert_ne!(built, appended, "{kind:?}");
        }
        assert!(chunks.take_demand().is_empty());
    }

    #[test]
    fn interning_reuses_extends_and_forks_epochs() {
        let (conn, chunks) = chunks();
        let logical = text(20, 200_000);
        let prepared = lv::prepare(LargeValueKind::String, &logical).unwrap();
        crate::options::block_on(store(&conn, &chunks, &prepared, false)).unwrap();
        let append = |value: &LargeValueRef, suffix: &str| match lv::append_tail(
            value,
            suffix.as_bytes().to_vec(),
        )
        .unwrap()
        {
            lv::TailOutcome::Updated(value) => value,
            other => panic!("{other:?}"),
        };
        let base = prepared.value_ref.clone();
        let one = append(&base, "a");
        let two = append(&one, "b");
        let epochs = || {
            crate::options::block_on(conn.query_row(
                "SELECT count(*) FROM _jazz_lv_epoch",
                [],
                |r| r.get::<_, i64>(0),
            ))
            .unwrap()
        };
        let cell_two = crate::options::block_on(intern(&conn, &chunks, &two)).unwrap();
        assert_eq!(cell_two % SPAN, 2);
        // A prefix of an epoch's edits names the same epoch.
        assert_eq!(
            crate::options::block_on(intern(&conn, &chunks, &one)).unwrap(),
            cell_two - 1
        );
        assert_eq!(
            crate::options::block_on(intern(&conn, &chunks, &base)).unwrap(),
            cell_two - 2
        );
        // An edit on its newest version extends it.
        let three = append(&two, "c");
        assert_eq!(
            crate::options::block_on(intern(&conn, &chunks, &three)).unwrap(),
            cell_two + 1
        );
        assert_eq!(epochs(), 1);
        // An edit on an older version forks a new epoch holding the shared
        // prefix; the old epoch keeps its edits.
        let fork = append(&one, "z");
        let cell_fork = crate::options::block_on(intern(&conn, &chunks, &fork)).unwrap();
        assert_ne!(cell_fork / SPAN, cell_two / SPAN);
        assert_eq!(cell_fork % SPAN, 2);
        assert_eq!(epochs(), 2);
        for (cell, value) in [(cell_two + 1, &three), (cell_fork, &fork)] {
            assert_eq!(
                &crate::options::block_on(chunks.descriptor(cell)).unwrap(),
                value
            );
            let mut expected = logical.clone();
            expected.extend(
                value
                    .edit_tail
                    .iter()
                    .flat_map(|edit| edit.insert_bytes.clone()),
            );
            assert_eq!(
                crate::options::block_on(chunks.materialize(ValueRef::Integer(cell))).unwrap(),
                expected
            );
        }
        // Epochs no cell names are freed by the next reclamation.
        crate::options::block_on(reclaim(&conn, &chunks, 64)).unwrap();
        assert_eq!(epochs(), 0);
    }

    #[test]
    fn an_absent_chunk_is_demand_not_an_answer() {
        let (conn, chunks) = chunks();
        let Sql::Integer(cell) = chunked(&conn, &chunks, LargeValueKind::String, &text(3, 100_000))
        else {
            unreachable!()
        };
        let value = crate::options::block_on(chunks.descriptor(cell)).unwrap();
        let (_, empty) = self::chunks();
        assert_eq!(
            crate::options::block_on(empty.value_bytes(&value))
                .unwrap_err()
                .code,
            ErrorCode::NotObserved
        );
        assert!(!empty.take_demand().is_empty());
    }

    /// A stored value of `len` bytes and its descriptor.
    fn stored(conn: &Storage, chunks: &Chunks, seed: u64, len: usize) -> LargeValueRef {
        let Sql::Integer(cell) = chunked(conn, chunks, LargeValueKind::String, &text(seed, len))
        else {
            unreachable!()
        };
        crate::options::block_on(chunks.descriptor(cell)).unwrap()
    }

    fn kept(chunks: &Chunks) -> Vec<LargeValueRef> {
        let state = chunks.state.lock().unwrap();
        let held: usize = state.values.iter().map(|(_, bytes)| bytes.len()).sum();
        assert_eq!(state.values_bytes, held, "values_bytes counts what is kept");
        state
            .values
            .iter()
            .map(|(value, _)| value.clone())
            .collect()
    }

    /// A value read whole is kept and read again without its nodes, until
    /// its tree is reclaimed: then it is absent again, a fetch demand.
    #[test]
    fn an_assembled_value_is_read_again_until_its_tree_is_forgotten() {
        let (conn, chunks) = chunks();
        let value = stored(&conn, &chunks, 1, 100_000);
        let bytes = crate::options::block_on(chunks.value_bytes(&value)).unwrap();
        assert_eq!(bytes, text(1, 100_000));
        assert_eq!(kept(&chunks), vec![value.clone()]);

        // Served from the kept bytes: the nodes are gone from memory and
        // there is no reader to fetch them from.
        let nodes = std::mem::take(&mut chunks.state.lock().unwrap().nodes);
        assert_eq!(
            crate::options::block_on(chunks.value_bytes(&value)).unwrap(),
            bytes
        );
        chunks.state.lock().unwrap().nodes = nodes;

        chunks.forget(&value.root.object_hash.0);
        assert!(kept(&chunks).is_empty());
        let error = crate::options::block_on(chunks.value_bytes(&value)).unwrap_err();
        assert_eq!(error.code, ErrorCode::NotObserved);
        assert!(!chunks.take_demand().is_empty());
    }

    /// At most `VALUES_MAX` values and `VALUES_MAX_BYTES` bytes are kept,
    /// least recently read first out; a value over the byte bound is not
    /// kept and evicts nothing.
    #[test]
    fn assembled_values_are_bounded_by_count_and_bytes() {
        let (conn, chunks) = chunks();
        let read = |value: &LargeValueRef| {
            crate::options::block_on(chunks.value_bytes(value)).unwrap();
        };
        let small: Vec<_> = (0..=VALUES_MAX as u64)
            .map(|seed| stored(&conn, &chunks, seed, 10_000))
            .collect();
        for value in &small[..VALUES_MAX] {
            read(value);
        }
        // Reading the first again makes the second the oldest.
        read(&small[0]);
        read(&small[VALUES_MAX]);
        let held = kept(&chunks);
        assert_eq!(held.len(), VALUES_MAX);
        assert!(!held.contains(&small[1]), "the least recently read went");
        assert!(held.contains(&small[0]) && held.contains(&small[VALUES_MAX]));

        // Three values of 1.5 MiB: the fourth MiB of a third does not fit.
        let big: Vec<_> = (100..103)
            .map(|seed| stored(&conn, &chunks, seed, 3 << 19))
            .collect();
        for value in &big {
            read(value);
        }
        let held = kept(&chunks);
        assert_eq!(held, big[1..].to_vec(), "bytes bound the cache");
        assert_eq!(chunks.state.lock().unwrap().values_bytes, 3 << 20);

        // One over the bound is read, but kept bytes stay as they were.
        let huge = stored(&conn, &chunks, 200, VALUES_MAX_BYTES + 1);
        read(&huge);
        assert_eq!(kept(&chunks), big[1..].to_vec());
    }

    #[test]
    fn unreferenced_trees_are_reclaimed_whole() {
        let (conn, chunks) = chunks();
        crate::options::block_on(conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, body);
             CREATE TABLE t__h (id INTEGER, body);",
        ))
        .unwrap();
        let table = Table {
            name: "t".to_owned(),
            stored: "t".to_owned(),
            columns: Vec::new(),
            references: Default::default(),
            policies: Default::default(),
            indexes: Vec::new(),
            branch_by: Vec::new(),
            branch_key_names: Vec::new(),
            provenance: Vec::new(),
            stored_provenance: Vec::new(),
            latest_only: false,
            partition_key: None,
        };
        let column = Column {
            name: "body".to_owned(),
            stored: "body".to_owned(),
            ty: crate::records::ValueType::String,
            default: None,
            json: false,
            json_type: None,
            variants: None,
            tags: None,
            merge: Default::default(),
            merge_fn: 1,
            null_reads: None,
            counting: None,
        };
        crate::options::block_on(conn.execute_batch(&triggers(&table, &[&column], None))).unwrap();
        let count = |sql: &str| {
            crate::options::block_on(conn.query_row(sql, [], |r| r.get::<_, i64>(0))).unwrap()
        };
        let one = chunked(&conn, &chunks, LargeValueKind::String, &text(4, 400_000));
        let two = chunked(&conn, &chunks, LargeValueKind::String, &text(5, 400_000));
        let nodes = count("SELECT count(*) FROM _jazz_lv_node");
        assert!(nodes > 8);
        crate::options::block_on(conn.execute("INSERT INTO t (id, body) VALUES (1, ?1)", [&one]))
            .unwrap();
        crate::options::block_on(
            conn.execute("INSERT INTO t__h (id, body) VALUES (1, ?1)", [&one]),
        )
        .unwrap();
        crate::options::block_on(conn.execute("INSERT INTO t (id, body) VALUES (2, ?1)", [&two]))
            .unwrap();
        // The tree of `two` is referenced once; `one` twice.
        crate::options::block_on(conn.execute("UPDATE t SET body = 'inline' WHERE id = 2", []))
            .unwrap();
        crate::options::block_on(conn.execute("DELETE FROM t WHERE id = 1", [])).unwrap();
        while crate::options::block_on(reclaim(&conn, &chunks, 3)).unwrap() > 0 {}
        let left = count("SELECT count(*) FROM _jazz_lv_node");
        assert!(
            left > 0 && left < nodes,
            "only `two`'s tree goes: {left} of {nodes}"
        );
        crate::options::block_on(conn.execute("DELETE FROM t__h", [])).unwrap();
        while crate::options::block_on(reclaim(&conn, &chunks, 3)).unwrap() > 0 {}
        assert_eq!(count("SELECT count(*) FROM _jazz_lv_node"), 0);
        assert_eq!(count("SELECT count(*) FROM _jazz_lv_reclaim"), 0);
    }

    #[test]
    fn one_trigger_set_counts_every_column_and_later_sets_add_columns() {
        let (conn, chunks) = chunks();
        crate::options::block_on(conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a, b);
             CREATE TABLE t__h (id INTEGER, a, b);",
        ))
        .unwrap();
        let table = Table {
            name: "t".to_owned(),
            stored: "t".to_owned(),
            columns: Vec::new(),
            references: Default::default(),
            policies: Default::default(),
            indexes: Vec::new(),
            branch_by: Vec::new(),
            branch_key_names: Vec::new(),
            provenance: Vec::new(),
            stored_provenance: Vec::new(),
            latest_only: false,
            partition_key: None,
        };
        let column = |name: &str| Column {
            name: name.to_owned(),
            stored: name.to_owned(),
            ty: crate::records::ValueType::String,
            default: None,
            json: false,
            json_type: None,
            variants: None,
            tags: None,
            merge: Default::default(),
            merge_fn: 1,
            null_reads: None,
            counting: None,
        };
        let (a, b, c) = (column("a"), column("b"), column("c"));
        crate::options::block_on(conn.execute_batch(&triggers(&table, &[&a, &b], None))).unwrap();
        let count = |sql: &str| {
            crate::options::block_on(conn.query_row(sql, [], |r| r.get::<_, i64>(0))).unwrap()
        };
        // One insert, delete and update trigger per table and history table.
        assert_eq!(
            count(
                "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name IN ('t', 't__h')"
            ),
            6
        );
        let values: Vec<lv::PreparedLargeValue> = (7..10)
            .map(|seed| lv::prepare(LargeValueKind::String, &text(seed, 300_000)).unwrap())
            .collect();
        for value in &values {
            crate::options::block_on(store(&conn, &chunks, value, false)).unwrap();
        }
        // A cell is interned right before the write that stores it.
        let cell = |i: usize| {
            Sql::Integer(
                crate::options::block_on(intern(&conn, &chunks, &values[i].value_ref)).unwrap(),
            )
        };
        // How many cells hold the value's tree: through its epochs, which
        // hold its root.
        let refs = |i: usize| {
            let refs: i64 = crate::options::block_on(conn.query_row(
                "SELECT coalesce(sum(refs), 0) FROM _jazz_lv_epoch WHERE root = ?1",
                [values[i].value_ref.root.object_hash.as_bytes().as_slice()],
                |r| r.get(0),
            ))
            .unwrap();
            let roots: i64 = crate::options::block_on(conn.query_row(
                "SELECT coalesce(sum(refs), 0) FROM _jazz_lv_root WHERE root = ?1",
                [values[i].value_ref.root.object_hash.as_bytes().as_slice()],
                |r| r.get(0),
            ))
            .unwrap();
            assert_eq!(roots, i64::from(refs > 0), "one epoch holds the root");
            refs
        };
        let (one, two, three) = (0, 1, 2);
        crate::options::block_on(conn.execute(
            "INSERT INTO t (id, a, b) VALUES (1, ?1, ?2)",
            [&cell(one), &cell(two)],
        ))
        .unwrap();
        assert_eq!((refs(one), refs(two)), (1, 1));
        // Swapping one column's tree releases the old and retains the new;
        // an unchanged column keeps its count.
        crate::options::block_on(
            conn.execute("UPDATE t SET a = ?1, b = b WHERE id = 1", [&cell(three)]),
        )
        .unwrap();
        assert_eq!((refs(one), refs(two), refs(three)), (0, 1, 1));
        // Moving an epoch between columns never frees it in between.
        crate::options::block_on(
            conn.execute("UPDATE t SET a = b, b = ?1 WHERE id = 1", [&cell(one)]),
        )
        .unwrap();
        assert_eq!((refs(one), refs(two), refs(three)), (1, 1, 0));
        crate::options::block_on(
            conn.execute("UPDATE t SET b = a, a = ?1 WHERE id = 1", [&cell(three)]),
        )
        .unwrap();
        assert_eq!((refs(one), refs(two), refs(three)), (0, 1, 1));
        // A column added later gets its own set beside the first.
        crate::options::block_on(
            conn.execute_batch("ALTER TABLE t ADD COLUMN c; ALTER TABLE t__h ADD COLUMN c;"),
        )
        .unwrap();
        crate::options::block_on(conn.execute_batch(&triggers(&table, &[&c], Some("c")))).unwrap();
        assert_eq!(
            count(
                "SELECT count(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name IN ('t', 't__h')"
            ),
            12
        );
        crate::options::block_on(conn.execute("UPDATE t SET c = ?1 WHERE id = 1", [&cell(one)]))
            .unwrap();
        assert_eq!((refs(one), refs(two), refs(three)), (1, 1, 1));
        crate::options::block_on(conn.execute("DELETE FROM t WHERE id = 1", [])).unwrap();
        assert_eq!((refs(one), refs(two), refs(three)), (0, 0, 0));
    }

    #[test]
    fn admission_checks_descriptors_against_their_tree() {
        let (conn, chunks) = chunks();
        let body = text(6, 300_000);
        let built = lv::prepare(LargeValueKind::String, &body).unwrap();
        // Pushed by a client: stored under receipts, never validated here.
        for chunk in &built.staged_chunks {
            crate::options::block_on(receive_pushed(
                &conn,
                &chunks,
                &request_of(&chunk.node_ref),
                chunk.encoded.clone(),
                0,
                b"",
            ))
            .unwrap();
        }
        let mut forged = built.value_ref.clone();
        forged.byte_length += 1;
        assert!(
            crate::options::block_on(admit(&conn, &chunks, &forged)).is_err(),
            "dishonest metrics"
        );
        crate::options::block_on(admit(&conn, &chunks, &built.value_ref)).unwrap();
        // Once validated, the root's base is trusted and checked directly.
        assert!(crate::options::block_on(admit(&conn, &chunks, &forged)).is_err());
        let appended = match lv::append_tail(&built.value_ref, b"!".to_vec()).unwrap() {
            lv::TailOutcome::Updated(value) => value,
            other => panic!("{other:?}"),
        };
        crate::options::block_on(admit(&conn, &chunks, &appended)).unwrap();

        // A tree with a node missing is refused.
        let other = lv::prepare(LargeValueKind::String, &text(7, 300_000)).unwrap();
        for chunk in other.staged_chunks.iter().skip(1) {
            crate::options::block_on(receive_pushed(
                &conn,
                &chunks,
                &request_of(&chunk.node_ref),
                chunk.encoded.clone(),
                0,
                b"",
            ))
            .unwrap();
        }
        assert!(crate::options::block_on(admit(&conn, &chunks, &other.value_ref)).is_err());
    }

    #[test]
    fn expired_receipts_release_unreferenced_pushes() {
        let (conn, chunks) = chunks();
        let built = lv::prepare(LargeValueKind::String, &text(8, 300_000)).unwrap();
        for chunk in &built.staged_chunks {
            crate::options::block_on(receive_pushed(
                &conn,
                &chunks,
                &request_of(&chunk.node_ref),
                chunk.encoded.clone(),
                1_000,
                b"",
            ))
            .unwrap();
        }
        let count = || {
            crate::options::block_on(conn.query_row(
                "SELECT count(*) FROM _jazz_lv_node",
                [],
                |r| r.get::<_, i64>(0),
            ))
            .unwrap()
        };
        let pushed = count();
        assert!(pushed > 2);
        crate::options::block_on(expire_receipts(&conn, 999)).unwrap();
        while crate::options::block_on(reclaim(&conn, &chunks, 64)).unwrap() > 0 {}
        assert_eq!(count(), pushed, "receipts still hold the nodes");
        crate::options::block_on(expire_receipts(&conn, 1_000)).unwrap();
        while crate::options::block_on(reclaim(&conn, &chunks, 64)).unwrap() > 0 {}
        assert_eq!(count(), 0, "nothing referenced them");
    }

    #[test]
    fn a_commit_settles_the_receipts_of_the_tree_it_references() {
        let (conn, chunks) = chunks();
        let receipts = || {
            crate::options::block_on(conn.query_row(
                "SELECT count(*) FROM _jazz_lv_receipt",
                [],
                |r| r.get::<_, i64>(0),
            ))
            .unwrap()
        };
        let push = |built: &lv::PreparedLargeValue| {
            for chunk in &built.staged_chunks {
                crate::options::block_on(receive_pushed(
                    &conn,
                    &chunks,
                    &request_of(&chunk.node_ref),
                    chunk.encoded.clone(),
                    1_000,
                    b"",
                ))
                .unwrap();
            }
        };
        let referenced = lv::prepare(LargeValueKind::String, &text(11, 300_000)).unwrap();
        let pending = lv::prepare(LargeValueKind::String, &text(12, 300_000)).unwrap();
        push(&referenced);
        push(&pending);
        let pending_nodes = pending.staged_chunks.len() as i64;
        assert!(receipts() > pending_nodes);
        crate::options::block_on(settle_receipts(
            &conn,
            &referenced.value_ref.root.object_hash,
            b"",
        ))
        .unwrap();
        // Only the other push, still ahead of its commit, keeps receipts,
        // so expiring them later touches nothing the commit holds.
        assert_eq!(receipts(), pending_nodes);
    }

    /// Recording a base on a root that is already queued for reclamation
    /// leaves the queue as it is. An upsert's update runs the triggers it
    /// fires with ABORT, whatever conflict clause they name, so a trigger
    /// that fired here and inserted the root again would fail the write.
    #[test]
    fn recording_a_base_on_a_queued_root_keeps_the_queue() {
        let (conn, chunks) = chunks();
        let built = lv::prepare(LargeValueKind::String, &text(11, 300_000)).unwrap();
        // Two uploads of the same value; the first ends before the second
        // finishes, which queues the shared root.
        for id in [[1; 32], [2; 32]] {
            crate::options::block_on(begin_upload(&conn, &id, 1_000)).unwrap();
            crate::options::block_on(stage_upload(
                &conn,
                &chunks,
                &id,
                &built.staged_chunks,
                false,
            ))
            .unwrap();
        }
        crate::options::block_on(end_upload(&conn, &[1; 32])).unwrap();
        crate::options::block_on(finish_upload(&conn, &built.value_ref)).unwrap();
        crate::options::block_on(finish_upload(&conn, &built.value_ref)).unwrap();
        let queued: i64 = crate::options::block_on(conn.query_row(
            "SELECT count(*) FROM _jazz_lv_reclaim WHERE root = ?1",
            [built.value_ref.root.object_hash.as_bytes().as_slice()],
            |r| r.get(0),
        ))
        .unwrap();
        assert_eq!(queued, 1);
        // Losing the last reference still queues the root exactly once.
        let root = built.value_ref.root.object_hash.as_bytes().to_vec();
        crate::options::block_on(
            conn.execute("UPDATE _jazz_lv_root SET refs = 1 WHERE root = ?1", [&root]),
        )
        .unwrap();
        crate::options::block_on(
            conn.execute("UPDATE _jazz_lv_root SET refs = 0 WHERE root = ?1", [&root]),
        )
        .unwrap();
        let queued: i64 = crate::options::block_on(conn.query_row(
            "SELECT count(*) FROM _jazz_lv_reclaim WHERE root = ?1",
            [&root],
            |r| r.get(0),
        ))
        .unwrap();
        assert_eq!(queued, 1);
    }

    #[test]
    fn ended_uploads_keep_only_what_a_row_references() {
        let (conn, chunks) = chunks();
        let count = || {
            crate::options::block_on(conn.query_row(
                "SELECT count(*) FROM _jazz_lv_node",
                [],
                |r| r.get::<_, i64>(0),
            ))
            .unwrap()
        };
        let kept = lv::prepare(LargeValueKind::String, &text(9, 300_000)).unwrap();
        let dropped = lv::prepare(LargeValueKind::String, &text(10, 300_000)).unwrap();
        for (id, built) in [([1; 32], &kept), ([2; 32], &dropped)] {
            crate::options::block_on(begin_upload(&conn, &id, 1_000)).unwrap();
            crate::options::block_on(stage_upload(
                &conn,
                &chunks,
                &id,
                &built.staged_chunks,
                false,
            ))
            .unwrap();
        }
        let staged = count();
        // An expiry pass before the leases age out keeps both uploads.
        assert_eq!(
            crate::options::block_on(expire_uploads(&conn, 999)).unwrap(),
            0
        );
        while crate::options::block_on(reclaim(&conn, &chunks, 64)).unwrap() > 0 {}
        assert_eq!(count(), staged, "the leases hold every staged node");
        // The first upload's row commits; the second is abandoned.
        crate::options::block_on(conn.execute(
            "INSERT INTO _jazz_lv_root (root, refs) VALUES (?1, 1)",
            [kept.value_ref.root.object_hash.as_bytes().as_slice()],
        ))
        .unwrap();
        crate::options::block_on(end_upload(&conn, &[1; 32])).unwrap();
        assert!(crate::options::block_on(touch_upload(&conn, &[2; 32], 1_500)).unwrap());
        assert_eq!(
            crate::options::block_on(expire_uploads(&conn, 1_500)).unwrap(),
            1
        );
        assert!(!crate::options::block_on(touch_upload(&conn, &[2; 32], 2_000)).unwrap());
        while crate::options::block_on(reclaim(&conn, &chunks, 64)).unwrap() > 0 {}
        assert_eq!(count(), kept.staged_chunks.len() as i64);
    }

    /// A file store with a directory chunk store, and a table `t` whose
    /// `body` cells are counted against their roots.
    struct Offloading {
        dir: std::path::PathBuf,
        path: std::path::PathBuf,
        conn: crate::storage::Storage,
        chunks: Arc<Chunks>,
        store: Arc<dyn ChunkStore>,
    }

    impl Drop for Offloading {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn offloading(name: &str) -> Offloading {
        let dir =
            std::env::temp_dir().join(format!("jazz-lv-offload-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let conn = Storage::open(&path).unwrap();
        let store: Arc<dyn ChunkStore> =
            Arc::new(crate::chunk_store::FileChunkStore::new(dir.join("chunks")).unwrap());
        let chunks = Chunks::new(
            Some(Arc::new(futures::lock::Mutex::new(
                Storage::open_read_only(&path, None).unwrap(),
            ))),
            Some(store.clone()),
            false,
        );
        crate::options::block_on(conn.execute_batch(DDL)).unwrap();
        crate::options::block_on(open_offload(&conn, &chunks)).unwrap();
        crate::options::block_on(conn.execute_batch(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, body);
             CREATE TABLE t__h (id INTEGER, body);",
        ))
        .unwrap();
        let table = Table {
            name: "t".to_owned(),
            stored: "t".to_owned(),
            columns: Vec::new(),
            references: Default::default(),
            policies: Default::default(),
            indexes: Vec::new(),
            branch_by: Vec::new(),
            branch_key_names: Vec::new(),
            provenance: Vec::new(),
            stored_provenance: Vec::new(),
            latest_only: false,
            partition_key: None,
        };
        let column = Column {
            name: "body".to_owned(),
            stored: "body".to_owned(),
            ty: crate::records::ValueType::String,
            default: None,
            json: false,
            json_type: None,
            variants: None,
            tags: None,
            merge: Default::default(),
            merge_fn: 1,
            null_reads: None,
            counting: None,
        };
        crate::options::block_on(conn.execute_batch(&triggers(&table, &[&column], None))).unwrap();
        Offloading {
            dir,
            path,
            conn,
            chunks,
            store,
        }
    }

    impl Offloading {
        /// Store a chunked value in row `id`.
        fn insert(&self, id: i64, prepared: &lv::PreparedLargeValue) -> Sql {
            crate::options::block_on(store(&self.conn, &self.chunks, prepared, false)).unwrap();
            let cell = Sql::Integer(
                crate::options::block_on(intern(&self.conn, &self.chunks, &prepared.value_ref))
                    .unwrap(),
            );
            crate::options::block_on(self.conn.execute(
                "INSERT INTO t (id, body) VALUES (?1, ?2)",
                crate::storage::params![id, cell],
            ))
            .unwrap();
            cell
        }

        fn put(&self, batch: &[(NodeKey, Vec<u8>)]) {
            for (key, bytes) in batch {
                crate::options::block_on(self.store.put(key, bytes)).unwrap();
            }
        }

        fn drop_bytes(&self, batch: &[(NodeKey, Vec<u8>)]) {
            for (key, _) in batch {
                crate::options::block_on(offloaded(&self.conn, key)).unwrap();
            }
        }

        fn delete_pending(&self) -> Vec<NodeKey> {
            let pending = crate::options::block_on(pending_deletes(&self.conn, 1_000)).unwrap();
            for key in &pending {
                crate::options::block_on(self.store.delete(key)).unwrap();
                crate::options::block_on(deleted(&self.conn, key)).unwrap();
            }
            pending
        }

        fn stored(&self, key: &NodeKey) -> bool {
            crate::options::block_on(self.store.get(key))
                .unwrap()
                .is_some()
        }

        fn count(&self, sql: &str) -> i64 {
            crate::options::block_on(self.conn.query_row(sql, [], |r| r.get(0))).unwrap()
        }

        fn reclaim_all(&self) {
            while crate::options::block_on(reclaim(&self.conn, &self.chunks, 1_000)).unwrap() > 0 {}
        }
    }

    fn keys(batch: &[(NodeKey, Vec<u8>)]) -> BTreeSet<NodeKey> {
        batch.iter().map(|(key, _)| *key).collect()
    }

    // The tests below are white-box: the windows between a SQLite commit
    // and a chunk-store operation (a put in flight while its node is
    // reclaimed, a node stored again while its delete waits, a crash
    // between a put and dropping the bytes) cannot be reached
    // deterministically through `Db`.

    /// Only leaves move; a moved leaf reads back from the chunk store into a
    /// cold cache; a reclaimed one is deleted there only after the
    /// reclamation, and nothing else is.
    #[test]
    fn moved_leaves_read_back_and_are_deleted_after_their_reclamation() {
        let o = offloading("read-back");
        let logical = text(11, 400_000);
        let prepared = lv::prepare(LargeValueKind::String, &logical).unwrap();
        let cell = o.insert(1, &prepared);
        let batch = crate::options::block_on(begin_offload(&o.conn, 1_000)).unwrap();
        let leaves = o.count(
            "SELECT count(*) FROM _jazz_lv_node n WHERE NOT EXISTS \
             (SELECT 1 FROM _jazz_lv_edge WHERE parent = n.hash)",
        );
        assert_eq!(batch.len() as i64, leaves, "every leaf, no branch");
        assert!(leaves > 4);
        o.put(&batch);
        o.drop_bytes(&batch);
        assert_eq!(
            o.count("SELECT count(*) FROM _jazz_lv_node WHERE bytes = X''"),
            leaves
        );
        assert_eq!(o.count("SELECT count(*) FROM _jazz_lv_offload"), 0);
        let cold = Chunks::new(
            Some(Arc::new(futures::lock::Mutex::new(
                Storage::open_read_only(&o.path, None).unwrap(),
            ))),
            Some(o.store.clone()),
            false,
        );
        assert_eq!(
            crate::options::block_on(cold.materialize(cell.as_ref())).unwrap(),
            logical
        );
        assert!(cold.take_demand().is_empty());
        // A second value keeps its leaves when the first goes.
        let other = text(12, 300_000);
        let kept = lv::prepare(LargeValueKind::String, &other).unwrap();
        o.insert(2, &kept);
        crate::options::block_on(o.conn.execute("DELETE FROM t WHERE id = 1", [])).unwrap();
        o.reclaim_all();
        assert!(batch.iter().all(|(key, _)| o.stored(key)), "not before");
        let deleted: BTreeSet<NodeKey> = o.delete_pending().into_iter().collect();
        assert_eq!(deleted, keys(&batch));
        assert!(batch.iter().all(|(key, _)| !o.stored(key)));
        assert!(
            o.count("SELECT count(*) FROM _jazz_lv_node") > 0,
            "the other value stays"
        );
    }

    /// A leaf reclaimed while its put is in flight: the put still lands,
    /// dropping the bytes finds no node, and the queued delete removes
    /// what the put wrote.
    #[test]
    fn a_leaf_reclaimed_mid_put_is_deleted_after_the_put_lands() {
        let o = offloading("mid-put");
        let logical = text(13, 300_000);
        let prepared = lv::prepare(LargeValueKind::String, &logical).unwrap();
        o.insert(1, &prepared);
        let batch = crate::options::block_on(begin_offload(&o.conn, 1_000)).unwrap();
        crate::options::block_on(o.conn.execute("DELETE FROM t WHERE id = 1", [])).unwrap();
        o.reclaim_all();
        assert_eq!(o.count("SELECT count(*) FROM _jazz_lv_node"), 0);
        o.put(&batch);
        o.drop_bytes(&batch);
        let deleted: BTreeSet<NodeKey> = o.delete_pending().into_iter().collect();
        assert_eq!(deleted, keys(&batch));
        assert!(batch.iter().all(|(key, _)| !o.stored(key)));
    }

    /// A crash after a put but before its bytes were dropped: the leaf is
    /// still marked, so the next pass puts it again (puts are idempotent).
    #[test]
    fn a_put_interrupted_before_the_bytes_drop_is_put_again() {
        let o = offloading("crash");
        let logical = text(14, 300_000);
        let prepared = lv::prepare(LargeValueKind::String, &logical).unwrap();
        o.insert(1, &prepared);
        let first = crate::options::block_on(begin_offload(&o.conn, 1_000)).unwrap();
        o.put(&first);
        let again = crate::options::block_on(begin_offload(&o.conn, 1_000)).unwrap();
        assert_eq!(keys(&again), keys(&first));
        o.put(&again);
        o.drop_bytes(&again);
        assert_eq!(o.count("SELECT count(*) FROM _jazz_lv_offload"), 0);
    }

    /// A reclaimed leaf stored again (a replica fetching it back, a client
    /// pushing it again) before its delete ran keeps its new bytes: the
    /// delete is cancelled and the leaf is queued to move again.
    #[test]
    fn a_leaf_stored_again_while_its_delete_waits_is_kept() {
        let o = offloading("restored");
        let logical = text(15, 300_000);
        let prepared = lv::prepare(LargeValueKind::String, &logical).unwrap();
        o.insert(1, &prepared);
        let batch = crate::options::block_on(begin_offload(&o.conn, 1_000)).unwrap();
        o.put(&batch);
        o.drop_bytes(&batch);
        crate::options::block_on(o.conn.execute("DELETE FROM t WHERE id = 1", [])).unwrap();
        o.reclaim_all();
        assert_eq!(
            o.count("SELECT count(*) FROM _jazz_lv_offload_delete"),
            batch.len() as i64
        );
        let cell = o.insert(2, &prepared);
        assert!(o.delete_pending().is_empty());
        assert_eq!(
            keys(&crate::options::block_on(begin_offload(&o.conn, 1_000)).unwrap()),
            keys(&batch)
        );
        let cold = Chunks::new(
            Some(Arc::new(futures::lock::Mutex::new(
                Storage::open_read_only(&o.path, None).unwrap(),
            ))),
            Some(o.store.clone()),
            false,
        );
        assert_eq!(
            crate::options::block_on(cold.materialize(cell.as_ref())).unwrap(),
            logical
        );
    }

    /// Leaves still held by an upload lease, a receipt or an unpushed mark
    /// stay in the file until they settle.
    #[test]
    fn leaves_still_being_staged_or_pushed_stay_in_the_file() {
        let o = offloading("held");
        let logical = text(16, 300_000);
        let prepared = lv::prepare(LargeValueKind::String, &logical).unwrap();
        crate::options::block_on(begin_upload(&o.conn, &[7; 32], 1_000)).unwrap();
        crate::options::block_on(stage_upload(
            &o.conn,
            &o.chunks,
            &[7; 32],
            &prepared.staged_chunks,
            true,
        ))
        .unwrap();
        assert!(
            crate::options::block_on(begin_offload(&o.conn, 1_000))
                .unwrap()
                .is_empty()
        );
        crate::options::block_on(end_upload(&o.conn, &[7; 32])).unwrap();
        assert!(
            crate::options::block_on(begin_offload(&o.conn, 1_000))
                .unwrap()
                .is_empty(),
            "unpushed"
        );
        let hashes: Vec<lv::ContentHash> = prepared
            .staged_chunks
            .iter()
            .map(|chunk| chunk.node_ref.object_hash)
            .collect();
        crate::options::block_on(mark_pushed(&o.conn, &hashes)).unwrap();
        assert!(
            !crate::options::block_on(begin_offload(&o.conn, 1_000))
                .unwrap()
                .is_empty()
        );
    }

    /// The triggers stores were given before [`COUNT_DDL`]: the reference the
    /// current ones must count like, and what existing stores still hold.
    fn earlier_triggers(target: &str, columns: &[&str], set: &str) -> String {
        let epoch =
            |cell: &str| format!("(CASE WHEN (typeof({cell}) = 'integer') THEN {cell} / 4096 END)");
        let each = |sep: &str, f: &dyn Fn(&str) -> String| {
            columns.iter().map(|c| f(c)).collect::<Vec<_>>().join(sep)
        };
        let count = |cell: String, by: &str, unless: Option<String>| {
            let unless = unless.map_or(String::new(), |other| {
                format!(" AND {} IS NOT {}", epoch(&cell), epoch(&other))
            });
            format!(
                "UPDATE _jazz_lv_epoch SET refs = refs {by} 1 WHERE id = {}{unless};",
                epoch(&cell)
            )
        };
        let (new, old) = (
            |c: &str| format!("NEW.\"{c}\""),
            |c: &str| format!("OLD.\"{c}\""),
        );
        format!(
            "CREATE TRIGGER \"{target}__lv_ins{set}\" AFTER INSERT ON \"{target}\" WHEN {} BEGIN {} END;\n\
             CREATE TRIGGER \"{target}__lv_del{set}\" AFTER DELETE ON \"{target}\" WHEN {} BEGIN {} END;\n\
             CREATE TRIGGER \"{target}__lv_upd{set}\" AFTER UPDATE OF {} ON \"{target}\" WHEN {} BEGIN {} {} END;\n",
            each(" OR ", &|c| format!("(typeof({}) = 'integer')", new(c))),
            each(" ", &|c| count(new(c), "+", None)),
            each(" OR ", &|c| format!("(typeof({}) = 'integer')", old(c))),
            each(" ", &|c| count(old(c), "-", None)),
            each(", ", &|c| format!("\"{c}\"")),
            each(" OR ", &|c| format!(
                "{} IS NOT {}",
                epoch(&old(c)),
                epoch(&new(c))
            )),
            each(" ", &|c| count(new(c), "+", Some(old(c)))),
            each(" ", &|c| count(old(c), "-", Some(new(c)))),
        )
    }

    fn counted_table(name: &str) -> Table {
        Table {
            name: name.to_owned(),
            stored: name.to_owned(),
            columns: Vec::new(),
            references: Default::default(),
            policies: Default::default(),
            indexes: Vec::new(),
            branch_by: Vec::new(),
            branch_key_names: Vec::new(),
            provenance: Vec::new(),
            stored_provenance: Vec::new(),
            latest_only: false,
            partition_key: None,
        }
    }

    fn large_column(name: &str) -> Column {
        Column {
            name: name.to_owned(),
            stored: name.to_owned(),
            ty: crate::records::ValueType::String,
            default: None,
            json: false,
            json_type: None,
            variants: None,
            tags: None,
            merge: Default::default(),
            merge_fn: 1,
            null_reads: None,
            counting: None,
        }
    }

    /// The triggers of `t` over `columns` as this build writes them.
    fn current_triggers(columns: &[&str], set: Option<&str>) -> String {
        let columns: Vec<Column> = columns.iter().map(|c| large_column(c)).collect();
        triggers(
            &counted_table("t"),
            &columns.iter().collect::<Vec<_>>(),
            set,
        )
    }

    /// SplitMix64: the same histories on every run.
    struct Draws(u64);

    impl Draws {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % n
        }
    }

    const EPOCHS: i64 = 12;

    /// Every epoch's id and count.
    fn counts(conn: &rusqlite::Connection) -> Vec<(i64, i64)> {
        let mut statement = conn
            .prepare_cached("SELECT id, refs FROM _jazz_lv_epoch ORDER BY id")
            .unwrap();
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    /// How many cells of `t` and `t__h` name epoch `id`, counted from the
    /// rows.
    fn naming(conn: &rusqlite::Connection, columns: &[&str], id: i64) -> i64 {
        let cells = |table: &str| {
            let named = |c: &&str| format!("(typeof({c}) = 'integer' AND {c} / 4096 = ?1)");
            let named: Vec<String> = columns.iter().map(named).collect();
            format!(
                "(SELECT coalesce(sum({}), 0) FROM {table})",
                named.join(" + ")
            )
        };
        conn.prepare_cached(&format!("SELECT {} + {}", cells("t"), cells("t__h")))
            .unwrap()
            .query_row([id], |row| row.get(0))
            .unwrap()
    }

    /// Run one drawn history on a store per script in `stores`, and check
    /// after every write that all hold the same counts, that each count is
    /// the number of cells naming its epoch, and that no epoch a cell names
    /// was freed. `archive` keeps the rows' old versions in `t__h` during a
    /// write, as the engine does.
    fn same_counts(
        seed: u64,
        columns: &[&str],
        archive: bool,
        stores: &[String],
    ) -> Result<(), String> {
        use rusqlite::types::Value;
        let stores: Vec<rusqlite::Connection> = stores
            .iter()
            .map(|triggers| {
                let conn = rusqlite::Connection::open_in_memory().unwrap();
                #[cfg(feature = "durable-object-limits")]
                crate::durable_object_limits::apply(&conn);
                let columns = columns.join(", ");
                conn.execute_batch(DDL).unwrap();
                conn.execute_batch(&format!(
                    "CREATE TABLE t (rid INTEGER PRIMARY KEY, n, {columns});
                     CREATE TABLE t__h (rid INTEGER PRIMARY KEY, n, {columns});"
                ))
                .unwrap();
                conn.execute_batch(triggers).unwrap();
                conn
            })
            .collect();
        let mut draws = Draws(seed);
        let cell = |draws: &mut Draws| {
            let number = draws.below(EPOCHS as u64 + 2) as i64 * 4096 + draws.below(4096) as i64;
            match draws.below(9) {
                0 => Value::Null,
                1 => Value::Text(number.to_string()),
                2 => Value::Blob(number.to_string().into_bytes()),
                3 => {
                    let texts = ["", "8192", "8192abc", " 8192", "1e4", "0x2000", "-4096"];
                    Value::Text(texts[draws.below(7) as usize].to_owned())
                }
                4 => Value::Integer(-number),
                _ => Value::Integer(number),
            }
        };
        let pick = |draws: &mut Draws| columns[draws.below(columns.len() as u64) as usize];
        for step in 0..120 {
            // Every epoch a drawn cell may name is interned before the write,
            // as the engine does.
            for conn in &stores {
                for id in 1..=EPOCHS {
                    conn.prepare_cached(
                        "INSERT OR IGNORE INTO _jazz_lv_epoch (id, root, base, edits, count)
                         VALUES (?1, ?2, x'', x'', 0)",
                    )
                    .unwrap()
                    .execute(rusqlite::params![id, [(id % 5) as u8]])
                    .unwrap();
                }
            }
            let mut params = vec![Value::Integer(1 + draws.below(8) as i64)];
            let sql = match draws.below(6) {
                0 | 1 => {
                    params.extend(columns.iter().map(|_| cell(&mut draws)));
                    let places: Vec<String> =
                        (0..columns.len()).map(|i| format!("?{}", i + 2)).collect();
                    let sets: Vec<String> = columns
                        .iter()
                        .map(|c| format!("{c} = excluded.{c}"))
                        .collect();
                    format!(
                        "INSERT INTO t (rid, {}) VALUES (?1, {}) ON CONFLICT (rid) DO UPDATE SET {}",
                        columns.join(", "),
                        places.join(", "),
                        sets.join(", ")
                    )
                }
                2 => {
                    params.push(cell(&mut draws));
                    format!("UPDATE t SET {} = ?2 WHERE rid = ?1", pick(&mut draws))
                }
                3 => {
                    params.push(cell(&mut draws));
                    format!("UPDATE t SET {} = ?2 WHERE rid >= ?1", pick(&mut draws))
                }
                4 => {
                    let (a, b) = (pick(&mut draws), pick(&mut draws));
                    if a == b {
                        "UPDATE t SET n = 1 WHERE rid = ?1".to_owned()
                    } else {
                        format!("UPDATE t SET {a} = {b}, {b} = {a} WHERE rid = ?1")
                    }
                }
                _ => "DELETE FROM t WHERE rid = ?1".to_owned(),
            };
            for conn in &stores {
                if archive {
                    conn.execute_batch("INSERT INTO t__h SELECT * FROM t")
                        .unwrap();
                }
                conn.prepare_cached(&sql)
                    .unwrap()
                    .execute(rusqlite::params_from_iter(&params))
                    .unwrap();
            }
            let check = |when: &str| {
                for conn in &stores {
                    let held = counts(conn);
                    if held != counts(&stores[0]) {
                        return Err(format!(
                            "seed {seed}, {when} step {step}: {sql} {params:?}: counts differ"
                        ));
                    }
                    for id in 1..=EPOCHS {
                        let refs = held.iter().find(|(held, _)| *held == id);
                        let (refs, cells) =
                            (refs.map_or(0, |(_, refs)| *refs), naming(conn, columns, id));
                        if refs != cells {
                            return Err(format!(
                                "seed {seed}, {when} step {step}: {sql} {params:?}: epoch {id} \
                                 counts {refs}, {cells} cells name it"
                            ));
                        }
                    }
                }
                Ok(())
            };
            check("after")?;
            if archive {
                for conn in &stores {
                    conn.execute_batch("DELETE FROM t__h").unwrap();
                }
                check("once history is dropped after")?;
            }
        }
        Ok(())
    }

    const COLUMNS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

    /// The triggers count exactly what stores written before `_jazz_lv_count`
    /// count, and what the rows hold: a count that is too low frees text a
    /// row still shows. The histories hold text and bytes that look like cell
    /// numbers, upserts, writes of several rows, and epochs swapped between
    /// columns.
    ///
    /// Not black box: which epochs a store counts is visible outside only once
    /// a wrong count has already freed a value.
    #[test]
    fn triggers_count_like_the_earlier_ones_and_like_the_rows() {
        for seed in 0..60 {
            let columns = &COLUMNS[..1 + (seed % 6) as usize];
            same_counts(
                seed,
                columns,
                false,
                &[
                    earlier_triggers("t", columns, ""),
                    current_triggers(columns, None),
                ],
            )
            .unwrap();
        }
    }

    /// The histories above do catch a wrong count: without the type check,
    /// text that looks like a number is counted as a cell.
    #[test]
    fn counting_without_the_type_check_is_caught() {
        let unchecked = current_triggers(&COLUMNS[..3], None)
            .replace("typeof(NEW.cell) = 'integer'", "NEW.cell IS NOT NULL");
        assert_ne!(unchecked, current_triggers(&COLUMNS[..3], None));
        for seed in 0..5 {
            same_counts(seed, &COLUMNS[..3], false, std::slice::from_ref(&unchecked)).unwrap_err();
        }
    }

    /// A store written before `_jazz_lv_count` gains large columns from this
    /// build: its earlier triggers go on counting the first columns, the
    /// current ones count the added columns, also where both name one epoch.
    ///
    /// SQLite leaves open which of two trigger sets fires first, so an epoch
    /// that one update moves from a column of one set to a column of the
    /// other may be released before it is retained. The old version, which
    /// the engine copies to `__h` before a later commit writes the row
    /// (`Store::snapshot`), holds it meanwhile. That was so between two
    /// earlier sets too.
    #[test]
    fn earlier_and_current_triggers_count_side_by_side() {
        let (first, added) = (&COLUMNS[..2], &COLUMNS[2..4]);
        let triggers = earlier_triggers("t", first, "")
            + &earlier_triggers("t__h", first, "")
            + &current_triggers(added, Some(added[0]));
        for seed in 0..30 {
            same_counts(seed, &COLUMNS[..4], true, std::slice::from_ref(&triggers)).unwrap();
        }
    }

    /// A table as wide as Durable Object SQLite allows takes the triggers
    /// under its limits (`durable_object_limits`), and they count its last
    /// column.
    #[test]
    fn the_widest_tables_triggers_fit_durable_object_limits() {
        let columns: Vec<String> = (0..90).map(|i| format!("c{i}")).collect();
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        #[cfg(feature = "durable-object-limits")]
        crate::durable_object_limits::apply(&conn);
        conn.execute_batch(DDL).unwrap();
        let list = columns.join(", ");
        conn.execute_batch(&format!(
            "CREATE TABLE t (rid INTEGER PRIMARY KEY, {list}); CREATE TABLE t__h ({list});
             INSERT INTO _jazz_lv_epoch (id, root, base, edits, count) VALUES (1, x'01', x'', x'', 0);"
        ))
        .unwrap();
        conn.execute_batch(&current_triggers(&columns, None))
            .unwrap();
        conn.execute_batch("INSERT INTO t (rid, c0, c89) VALUES (1, 4096, 'text')")
            .unwrap();
        conn.execute_batch("UPDATE t SET c0 = 'text', c89 = 4097")
            .unwrap();
        assert_eq!(counts(&conn), [(1, 1)]);
        conn.execute_batch("DELETE FROM t").unwrap();
        assert_eq!(counts(&conn), []);
    }
}
