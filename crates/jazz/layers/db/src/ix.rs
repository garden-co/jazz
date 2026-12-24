//! Specialised indexes (SPEC 20): text, vector and geo indexes as shadow
//! tables in plain SQLite, kept in step with their rows inside the same
//! transaction.
//!
//! The framework here owns everything kinds share:
//!
//! - **Storage.** `_jazz_ix` records each index (kind, encoding, canonical
//!   declaration bytes, build state); each index's shadow tables are named
//!   `_jazz_ix_<stored table>__<index>_<part>`, rowid tables only.
//! - **Maintenance.** Three triggers per indexed table (`AFTER INSERT`,
//!   `AFTER DELETE`, `AFTER UPDATE OF` the indexed columns and `_state`)
//!   record changed `rid`s in `_jazz_ix_dirty`. They see every write to the
//!   current table, so no write site knows about indexes. [`drain`] turns
//!   the queue into shadow rows: before the outermost savepoint is
//!   released (see [`Storage::scope`]) and before any read of
//!   a shadow table.
//! - **Builds.** A new or changed declaration is built in bounded batches
//!   ([`build_batch`]), each its own transaction, with `state = 0` until done.
//! - **Queries.** A kind plans a search as a candidate relation
//!   `ix(rid, score)`, either SQL ([`Candidates::Sql`]) or scored in Rust
//!   over the rows the query's other clauses match ([`Candidates::Scored`]).
//!   Scores are smaller-better everywhere, so `$score` ascending is best
//!   first.
//!
//! A kind ([`Kind`]) only maps one row's indexed values to its shadow rows
//! and an op to its candidates: the pure parts live in `jazz-index`.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::Arc;

use crate::storage::{Cell as ValueRef, OptionalExtension as _, SqlConnection, Storage, params};

use crate::options::{Error, ErrorCode, Reason};
use crate::query::{IndexOp, IndexSearch, Predicate, Query};
use crate::records::Value;
use crate::values::{Column, Schema, Sql, Table, quote, storage};
use jazz_model::model::public_schema::{SpecialisedIndex, SpecialisedIndexKind};

/// The registry and the dirty queue.
pub(crate) const DDL: &str = "\
CREATE TABLE IF NOT EXISTS _jazz_ix (tbl TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL, \
 encoding TEXT NOT NULL, decl BLOB NOT NULL, state INTEGER NOT NULL, built INTEGER NOT NULL DEFAULT 0, \
 build_to INTEGER NOT NULL DEFAULT 0, \
 PRIMARY KEY (tbl, name));
CREATE TABLE IF NOT EXISTS _jazz_ix_dirty (tbl TEXT NOT NULL, rid INTEGER NOT NULL, PRIMARY KEY (tbl, rid));
CREATE TABLE IF NOT EXISTS _jazz_ix_incomplete (tbl TEXT NOT NULL, rid INTEGER NOT NULL, PRIMARY KEY (tbl, rid));";

/// `_jazz_ix.state` of an index still being built.
pub(crate) const STATE_BUILDING: i64 = 0;
/// `_jazz_ix.state` of a built index.
pub(crate) const STATE_READY: i64 = 1;

/// Rows a build batch indexes, each batch its own transaction.
pub(crate) const BUILD_BATCH: usize = 512;

/// Rows a drain reads from the queue at a time.
const DRAIN_BATCH: usize = 512;

/// Most candidate rows a Rust-scored search scores (SPEC 20.5).
pub(crate) const VECTOR_EXACT_MAX: usize = 50_000;

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static VECTOR_CAP: std::cell::Cell<usize> = const { std::cell::Cell::new(VECTOR_EXACT_MAX) };
}

/// Lower this thread's vector candidate cap, for a test to reach it.
#[cfg(any(test, feature = "testing"))]
pub fn set_vector_cap_for_test(cap: Option<usize>) {
    VECTOR_CAP.with(|c| c.set(cap.unwrap_or(VECTOR_EXACT_MAX)));
}

/// The vector candidate cap in force.
pub(crate) fn vector_cap() -> usize {
    #[cfg(any(test, feature = "testing"))]
    return VECTOR_CAP.with(std::cell::Cell::get);
    #[cfg(not(any(test, feature = "testing")))]
    VECTOR_EXACT_MAX
}

/// The name prefix of an index's shadow tables.
pub(crate) fn prefix(stored_table: &str, index: &str) -> String {
    format!("_jazz_ix_{stored_table}__{index}")
}

/// One shadow table of an index: `prefix` and `part`.
pub(crate) fn shadow(prefix: &str, part: &str) -> String {
    format!("{prefix}_{part}")
}

// ---------------------------------------------------------------------------
// Kinds
// ---------------------------------------------------------------------------

/// One indexed cell, as its kind reads it: the column's logical value
/// (a large value's whole text or bytes).
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Cell {
    Null,
    Text(String),
    Bytes(Vec<u8>),
    Real(f64),
    Integer(i64),
}

/// What a kind contributes: storage, maintenance and a query operator.
///
/// Implementations are pure functions of their inputs plus SQL over their
/// own shadow tables (`INV-IX-1`): no corpus statistics, no reads of other
/// rows. Every shadow table is a rowid table named [`shadow`]`(prefix,
/// part)`.
#[allow(async_fn_in_trait)]
pub(crate) trait Kind {
    /// `_jazz_ix.encoding`: every byte-level choice the shadow rows depend
    /// on. A change rebuilds the index (`INV-IX-5`).
    fn encoding(&self) -> String;
    /// `CREATE TABLE IF NOT EXISTS` (and indexes) of the shadow tables.
    fn ddl(&self, prefix: &str) -> String;
    /// Replace row `rid`'s shadow rows by those of its indexed `cells`
    /// (in [`SpecialisedIndexKind::columns`] order), or delete them
    /// (`None`: the row is gone or deleted).
    async fn write<Driver: SqlConnection>(
        &self,
        conn: &Storage<Driver>,
        prefix: &str,
        rid: i64,
        cells: Option<&[Cell]>,
    ) -> Result<(), Error>;
    /// Whether [`Self::admit`] counts anything, and so needs the rows the
    /// reader may read.
    fn capped(&self) -> bool {
        false
    }
    /// Refuse `op` before it runs if it is over the kind's caps (SPEC
    /// 20.12): a typed error. A cap counts only `readable` rows, when a
    /// read policy applies, so no refusal depends on a row the reader may
    /// not read (SPEC 20.7).
    async fn admit<Driver: SqlConnection>(
        &self,
        _conn: &Storage<Driver>,
        _prefix: &str,
        _op: &IndexOp,
        _readable: Option<&Readable>,
    ) -> Result<(), Error> {
        Ok(())
    }
    /// Plan `op` (already checked against the declaration by query
    /// validation): its candidate relation. `bind` binds a parameter and
    /// returns its placeholder. `only`, when the query pins its rows by id
    /// (a live search's re-check does), is a statement listing their rids:
    /// a kind whose relation would otherwise read every match first reads
    /// those rows' shadow rows alone (SPEC 20.8, `INV-IX-4`).
    fn plan(
        &self,
        prefix: &str,
        op: &IndexOp,
        only: Option<&str>,
        bind: &mut dyn FnMut(Sql) -> String,
    ) -> Result<Candidates, Error>;
}

/// The implementation of one index's kind.
pub(crate) enum AnyKind {
    Text(text::Text),
    Vector(vector::Vector),
    Geo(geo::Geo),
    #[cfg(any(test, feature = "testing"))]
    Words(test_kind::Words),
    #[cfg(any(test, feature = "testing"))]
    Near(test_kind::Near),
}

macro_rules! each_kind {
    ($any:expr, $kind:ident => $call:expr) => {
        match $any {
            AnyKind::Text($kind) => $call,
            AnyKind::Vector($kind) => $call,
            AnyKind::Geo($kind) => $call,
            #[cfg(any(test, feature = "testing"))]
            AnyKind::Words($kind) => $call,
            #[cfg(any(test, feature = "testing"))]
            AnyKind::Near($kind) => $call,
        }
    };
}

impl Kind for AnyKind {
    fn encoding(&self) -> String {
        each_kind!(self, kind => kind.encoding())
    }

    fn ddl(&self, prefix: &str) -> String {
        each_kind!(self, kind => kind.ddl(prefix))
    }

    async fn write<Driver: SqlConnection>(
        &self,
        conn: &Storage<Driver>,
        prefix: &str,
        rid: i64,
        cells: Option<&[Cell]>,
    ) -> Result<(), Error> {
        each_kind!(self, kind => kind.write(conn, prefix, rid, cells).await)
    }

    fn capped(&self) -> bool {
        each_kind!(self, kind => kind.capped())
    }

    async fn admit<Driver: SqlConnection>(
        &self,
        conn: &Storage<Driver>,
        prefix: &str,
        op: &IndexOp,
        readable: Option<&Readable>,
    ) -> Result<(), Error> {
        each_kind!(self, kind => kind.admit(conn, prefix, op, readable).await)
    }

    fn plan(
        &self,
        prefix: &str,
        op: &IndexOp,
        only: Option<&str>,
        bind: &mut dyn FnMut(Sql) -> String,
    ) -> Result<Candidates, Error> {
        each_kind!(self, kind => kind.plan(prefix, op, only, bind))
    }
}

/// A search's candidate relation `ix(rid, score)`, score smaller-better.
pub(crate) enum Candidates {
    /// The body of `ix(rid, score) AS (...)`, reading only the kind's
    /// shadow tables.
    Sql(String),
    /// Scored in Rust: the rows the query's other clauses and policy match
    /// (filter-first, at most [`VECTOR_EXACT_MAX`]), each with its payload
    /// from one shadow table, keep the best `k` by `(score, id)`.
    Scored(Box<dyn Scorer>),
}

/// The Rust step of a [`Candidates::Scored`] search.
pub(crate) trait Scorer {
    /// The shadow table part and column holding each row's payload.
    fn payload(&self) -> (&'static str, &'static str);
    /// How many rows to keep.
    fn k(&self) -> usize;
    /// One row's score (smaller is better), from its payload.
    fn score(&self, payload: ValueRef<'_>) -> Result<f64, Error>;
}

/// The kind that implements `index`, with `columns` its stored columns.
pub(crate) fn kind_for(index: &SpecialisedIndex, columns: &[&Column]) -> Result<AnyKind, Error> {
    #[cfg(any(test, feature = "testing"))]
    if let Some(kind) = test_kind::override_for(index, columns) {
        return Ok(kind);
    }
    Ok(match &index.kind {
        SpecialisedIndexKind::Text {
            fields,
            analyzer,
            prefix,
        } => AnyKind::Text(text::Text::new(
            analyzer,
            fields
                .values()
                .map(|field| (field.weight, field.length))
                .collect(),
            *prefix,
        )?),
        SpecialisedIndexKind::Vector { metric, .. } => {
            let dimensions = columns.first().and_then(|column| {
                match crate::values::unwrap_nullable_type(&column.ty) {
                    crate::records::ValueType::Vector(n) => Some(*n as usize),
                    _ => None,
                }
            });
            AnyKind::Vector(vector::Vector::new(*metric, dimensions))
        }
        SpecialisedIndexKind::Geo { .. } => AnyKind::Geo(geo::Geo),
    })
}

// ---------------------------------------------------------------------------
// Errors (SPEC 20.11)
// ---------------------------------------------------------------------------

fn typed(code: ErrorCode, reason: Reason, message: String) -> Error {
    let mut error = Error::new(code, message);
    error.reason = Some(reason);
    error
}

pub(crate) fn server_only(table: &str, index: &str) -> Error {
    typed(
        ErrorCode::Query,
        Reason::IndexServerOnly,
        format!("index `{table}.{index}` is server-only"),
    )
}

pub(crate) fn unsupported_upstream(table: &str, index: &str) -> Error {
    typed(
        ErrorCode::Query,
        Reason::IndexSearchUnsupportedUpstream,
        format!("the server does not support index search (index `{table}.{index}`)"),
    )
}

/// A search for one user that another identity's link would ask the server
/// for (SPEC 20.9).
pub(crate) fn unsupported_for_another(table: &str, index: &str) -> Error {
    crate::values::query_error(format!(
        "index search through the server for a user other than the client's own is not supported \
         yet (index `{table}.{index}`); a one-shot local-first search that does not wait for the \
         server works, over the rows this client already holds"
    ))
}

/// A search of rows other than the current ones.
pub(crate) fn unsupported_cut() -> Error {
    crate::values::unsupported(
        "index search at Remote tier or as of a cut (searches read the current rows)",
    )
}

/// A `Remote` search other than a one-shot read outside a transaction.
pub(crate) fn unsupported_remote(what: &str) -> Error {
    crate::values::unsupported(format!(
        "{what} at Remote tier (a one-shot search outside a transaction works there)"
    ))
}

pub(crate) fn building(table: &str, index: &str) -> Error {
    typed(
        ErrorCode::Backpressure,
        Reason::IndexBuilding,
        format!("index `{table}.{index}` is still being built; retry later"),
    )
}

pub(crate) fn vector_unbounded(table: &str, index: &str) -> Error {
    typed(
        ErrorCode::Query,
        Reason::VectorSearchUnbounded,
        format!(
            "unfiltered vector search on the server needs an ANN index (`ann: \"ivf\"`), \
             not supported yet (index `{table}.{index}`: filter the query by an indexed column)"
        ),
    )
}

pub(crate) fn too_broad(detail: String) -> Error {
    typed(ErrorCode::Query, Reason::SearchTooBroad, detail)
}

pub(crate) fn query_too_long(detail: String) -> Error {
    typed(ErrorCode::Query, Reason::SearchQueryTooLong, detail)
}

pub(crate) fn candidates_over_cap(table: &str, index: &str) -> Error {
    typed(
        ErrorCode::Query,
        Reason::VectorCandidatesOverCap,
        format!(
            "a search on index `{table}.{index}` would score more than {} candidate rows; \
             narrow the query's other filters",
            vector_cap()
        ),
    )
}

// ---------------------------------------------------------------------------
// The registry
// ---------------------------------------------------------------------------

/// The rows of a searched table that a reader may read, as a correlated
/// condition on a `rid`. Its SQL numbers its parameters from `?1`, so a
/// statement using it binds [`Self::params`] first.
pub(crate) struct Readable {
    /// The table as this read sees it (its branch view included).
    pub source: String,
    /// Liveness and the read policy, over the source as `t`.
    pub cond: String,
    pub params: Vec<Sql>,
}

impl Readable {
    /// The condition that `rid` (an SQL expression) is a readable row.
    pub(crate) fn exists(&self, rid: &str) -> String {
        format!(
            "EXISTS (SELECT 1 FROM {} AS t WHERE t.rid = {rid} AND {})",
            self.source, self.cond
        )
    }
}

/// One maintained index.
pub(crate) struct Index {
    /// The logical table name, for errors.
    pub table: String,
    /// The stored table it indexes.
    pub stored: String,
    pub decl: SpecialisedIndex,
    pub prefix: String,
    pub kind: AnyKind,
    /// The indexed stored columns, in [`SpecialisedIndexKind::columns`]
    /// order.
    pub columns: Vec<Column>,
}

/// The indexes a store maintains, by stored table.
#[derive(Default)]
pub(crate) struct Indexes {
    pub by_table: Rc<BTreeMap<String, Vec<Rc<Index>>>>,
    /// Every declared index, maintained or not (server-only ones on a
    /// client), by logical table and name.
    pub declared: BTreeMap<(String, String), SpecialisedIndex>,
    pub chunks: Option<Arc<crate::large::Chunks>>,
    /// The indexes whose last build batch failed, by stored table and
    /// name: the logical table, and why (see [`batch_ended`]).
    pub build_errors: BTreeMap<(String, String), (String, Error)>,
    /// The schema version and replica-ness [`reconcile`] last ran for.
    pub reconciled: Option<For>,
}

/// What a store's indexes are maintained for: the current schema's version,
/// and whether the store is a replica.
pub(crate) type For = (crate::ids::SchemaVersionId, bool);

/// What [`reconcile`] sets in a registry. The tables and triggers it goes
/// with are undone when a scope around it rolls back, so the registry is
/// too: each scope's undo log ([`crate::values`]) keeps it as it was.
pub(crate) struct Before {
    by_table: Rc<BTreeMap<String, Vec<Rc<Index>>>>,
    declared: BTreeMap<(String, String), SpecialisedIndex>,
    reconciled: Option<For>,
}

impl Indexes {
    fn before(&self) -> Before {
        Before {
            by_table: self.by_table.clone(),
            declared: self.declared.clone(),
            reconciled: self.reconciled,
        }
    }
}

/// Put the registry of the store at `key` back as it was.
pub(crate) fn restore(key: usize, before: Before) {
    let Some(registry) = registered(key) else {
        return;
    };
    let mut registry = registry.borrow_mut();
    registry.by_table = before.by_table;
    registry.declared = before.declared;
    registry.reconciled = before.reconciled;
}

thread_local! {
    /// By connection (see [`crate::values`]'s undo logs): the indexes it
    /// maintains, which [`drain`] needs where only the connection is at
    /// hand (releasing the outermost savepoint).
    static REGISTRY: RefCell<HashMap<usize, Rc<RefCell<Indexes>>>> = RefCell::default();
}

/// `conn`'s registry, created empty on first use.
pub(crate) fn registry<Driver: SqlConnection>(conn: &Storage<Driver>) -> Rc<RefCell<Indexes>> {
    REGISTRY.with(|registry| registry.borrow_mut().entry(conn.key()).or_default().clone())
}

fn registered(key: usize) -> Option<Rc<RefCell<Indexes>>> {
    // `try_with`: a store dropped at thread exit still runs SQL.
    REGISTRY
        .try_with(|registry| registry.borrow().get(&key).cloned())
        .ok()
        .flatten()
}

/// What a store maintains, held apart from its registry so nothing borrows
/// that while SQL runs.
struct Maintained {
    by_table: Rc<BTreeMap<String, Vec<Rc<Index>>>>,
    chunks: Option<Arc<crate::large::Chunks>>,
}

/// What the store at `key` maintains; `None` when it indexes nothing.
fn maintained(key: usize) -> Option<Maintained> {
    let registry = registered(key)?;
    let registry = registry.borrow();
    (!registry.by_table.is_empty()).then(|| Maintained {
        by_table: registry.by_table.clone(),
        chunks: registry.chunks.clone(),
    })
}

/// Drop `conn`'s registry as it closes.
pub(crate) fn forget<Driver: SqlConnection>(conn: &Storage<Driver>) {
    let _ = REGISTRY.try_with(|registry| registry.borrow_mut().remove(&conn.key()));
}

// ---------------------------------------------------------------------------
// Reconciling declarations with the store
// ---------------------------------------------------------------------------

struct Recorded {
    kind: String,
    encoding: String,
    decl: Vec<u8>,
}

impl Recorded {
    /// Whether this is `index`, as this build would store it.
    fn holds(&self, index: &Index) -> bool {
        self.kind == index.decl.kind.kind_name().as_str()
            && self.encoding == index.kind.encoding()
            && self.decl == stored_decl_bytes(index)
    }
}

async fn recorded<Driver: SqlConnection>(
    conn: &Storage<Driver>,
) -> Result<BTreeMap<(String, String), Recorded>, Error> {
    let mut statement = conn
        .prepare(
            "SELECT tbl, name, kind, encoding, decl FROM _jazz_ix",
            false,
        )
        .map_err(storage)?;
    statement
        .query_map([], |r| {
            Ok((
                (r.get::<_, String>(0)?, r.get::<_, String>(1)?),
                Recorded {
                    kind: r.get(2)?,
                    encoding: r.get(3)?,
                    decl: r.get(4)?,
                },
            ))
        })
        .await
        .map_err(storage)?
        .collect()
        .await
        .map_err(storage)
}

/// Each kind's shadow table parts (SPEC 20.2), by `_jazz_ix.kind`: what
/// dropping an index drops, whatever kind implements it now.
fn kind_parts(kind: &str) -> &'static [&'static str] {
    match kind {
        "text" => &["terms", "post"],
        "vector" => &["vec"],
        "geo" => &["geo"],
        _ => &[],
    }
}

/// The indexes a store maintains under a schema, by stored table and name,
/// and every one the schema declares, by logical table and name.
struct Wanted {
    desired: BTreeMap<(String, String), Rc<Index>>,
    declared: BTreeMap<(String, String), SpecialisedIndex>,
}

/// What `schema` (the current schema, under its stored names) declares. A
/// client (`replica`) leaves server-only indexes out.
fn wanted(schema: &Schema, replica: bool) -> Result<Wanted, Error> {
    let mut desired: BTreeMap<(String, String), Rc<Index>> = BTreeMap::new();
    let mut declared = BTreeMap::new();
    for table in schema.tables.values() {
        let Some(jazz_table) = schema.jazz.tables().iter().find(|t| t.name == table.name) else {
            continue;
        };
        for decl in &jazz_table.specialised_indexes {
            declared.insert((table.name.clone(), decl.name.clone()), decl.clone());
            if replica && decl.server_only {
                continue;
            }
            let columns: Vec<Column> = decl
                .kind
                .columns()
                .into_iter()
                .map(|name| {
                    table.column(name).cloned().ok_or_else(|| {
                        Error::new(
                            ErrorCode::Schema,
                            format!("index {}.{}: no column {name}", table.name, decl.name),
                        )
                    })
                })
                .collect::<Result<_, _>>()?;
            let kind = kind_for(decl, &columns.iter().collect::<Vec<_>>())?;
            desired.insert(
                (table.stored.clone(), decl.name.clone()),
                Rc::new(Index {
                    table: table.name.clone(),
                    stored: table.stored.clone(),
                    prefix: prefix(&table.stored, &decl.name),
                    decl: decl.clone(),
                    kind,
                    columns,
                }),
            );
        }
    }
    Ok(Wanted { desired, declared })
}

/// `conn` now maintains `wanted`, for `of`.
fn register<Driver: SqlConnection>(conn: &Storage<Driver>, wanted: Wanted, of: For) {
    let mut by_table: BTreeMap<String, Vec<Rc<Index>>> = BTreeMap::new();
    for ((tbl, _), index) in wanted.desired {
        by_table.entry(tbl).or_default().push(index);
    }
    let registry = registry(conn);
    let mut registry = registry.borrow_mut();
    crate::values::indexes_changing(conn.key(), || registry.before());
    registry.by_table = Rc::new(by_table);
    registry.declared = wanted.declared;
    registry.reconciled = Some(of);
    registry.build_errors.clear();
}

/// Register the indexes a read-only store holds, writing nothing: its
/// writer reconciled them. Whether they are the ones `schema` declares; if
/// not, the writer is yet to [`reconcile`] them, and nothing is registered.
pub(crate) async fn adopt<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    schema: &Schema,
    of: For,
) -> Result<bool, Error> {
    let wanted = wanted(schema, of.1)?;
    let held = if crate::schema_objects::has_table(conn, "_jazz_ix").await? {
        recorded(conn).await?
    } else {
        BTreeMap::new()
    };
    let in_line = held.len() == wanted.desired.len()
        && wanted
            .desired
            .iter()
            .all(|(key, index)| held.get(key).is_some_and(|old| old.holds(index)));
    if in_line {
        register(conn, wanted, of);
    }
    Ok(in_line)
}

/// Bring the store's indexes in line with `schema` (see [`wanted`]): drop
/// removed ones, (re)create new and changed ones as building, and (re)write
/// each indexed table's triggers. Runs inside the caller's transaction;
/// builds happen later, in [`build_batch`].
pub(crate) async fn reconcile<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    schema: &Schema,
    of: For,
) -> Result<(), Error> {
    let wanted = wanted(schema, of.1)?;
    let desired = &wanted.desired;
    // A store whose schemas never declared a specialised index gets none of
    // the framework's tables: opening it creates no schema objects.
    if desired.is_empty() && !crate::schema_objects::has_table(conn, "_jazz_ix").await? {
        register(conn, wanted, of);
        return Ok(());
    }
    crate::db::execute_script(conn, DDL).await?;
    let recorded = recorded(conn).await?;
    for ((tbl, name), old) in &recorded {
        let keep = desired
            .get(&(tbl.clone(), name.clone()))
            .is_some_and(|index| old.holds(index));
        if keep {
            continue;
        }
        // Removed or changed: its shadow tables go (a changed one is
        // recreated below and rebuilt).
        let prefix = prefix(tbl, name);
        let mut ddl = String::new();
        for part in kind_parts(&old.kind) {
            ddl.push_str(&format!(
                "DROP TABLE IF EXISTS {};\n",
                quote(&shadow(&prefix, part))
            ));
        }
        crate::db::execute_script(conn, &ddl).await?;
        conn.execute(
            "DELETE FROM _jazz_ix WHERE tbl = ?1 AND name = ?2",
            [tbl, name],
        )
        .await
        .map_err(storage)?;
    }
    for ((tbl, name), index) in desired {
        let unchanged = recorded
            .get(&(tbl.clone(), name.clone()))
            .is_some_and(|old| old.holds(index));
        if unchanged {
            continue;
        }
        crate::db::execute_script(conn, &index.kind.ddl(&index.prefix)).await?;
        // A build covers the rows stored as it starts, so it stops at the
        // highest `rid` there is now. An empty table's index has none to
        // cover: it is built as soon as it exists.
        let build_to: Option<i64> = conn
            .query_row(&format!("SELECT max(rid) FROM {}", quote(tbl)), [], |r| {
                r.get(0)
            })
            .await
            .map_err(storage)?;
        conn.execute(
            "INSERT INTO _jazz_ix (tbl, name, kind, encoding, decl, state, built, build_to) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, -9223372036854775808, ?7)",
            params![
                tbl,
                name,
                index.decl.kind.kind_name().as_str(),
                index.kind.encoding(),
                stored_decl_bytes(index),
                match build_to {
                    Some(_) => STATE_BUILDING,
                    None => STATE_READY,
                },
                build_to.unwrap_or(i64::MIN)
            ],
        )
        .await
        .map_err(storage)?;
    }
    let mut by_table: BTreeMap<&String, Vec<Rc<Index>>> = BTreeMap::new();
    for ((tbl, _), index) in desired {
        by_table.entry(tbl).or_default().push(index.clone());
    }
    conn.execute_batch(
        "DELETE FROM _jazz_ix_incomplete WHERE tbl NOT IN (SELECT tbl FROM _jazz_ix)",
    )
    .await
    .map_err(storage)?;
    // Triggers: every table that has (or had) an index gets the set its
    // indexes need now, or none.
    let existing: Vec<String> = crate::schema_objects::triggers(conn)
        .await?
        .into_iter()
        .filter(|trigger| trigger.name.contains("__jazz_ix_"))
        .map(|trigger| trigger.table)
        .collect();
    let mut ddl = String::new();
    for tbl in existing
        .iter()
        .chain(by_table.keys().copied())
        .collect::<BTreeSet<_>>()
    {
        ddl.push_str(&triggers(tbl, by_table.get(tbl).map(Vec::as_slice)));
        if !by_table.contains_key(tbl) {
            // Nothing indexes it any more: its queued rows have no index.
            conn.execute("DELETE FROM _jazz_ix_dirty WHERE tbl = ?1", [tbl])
                .await
                .map_err(storage)?;
        }
    }
    crate::db::execute_script(conn, &ddl).await?;
    register(conn, wanted, of);
    Ok(())
}

/// The canonical declaration bytes `_jazz_ix.decl` records: the
/// declaration with each column under its stored name, so a column
/// rename that keeps the stored column keeps the index.
fn stored_decl_bytes(index: &Index) -> Vec<u8> {
    index.stored_decl().canonical_bytes()
}

/// `decl` with its columns named as `table` stores them (`None` when it
/// names a column `table` lacks). Declarations are compared, hashed and
/// recorded in this form (SPEC 20.4), so a migration that only renames an
/// indexed column changes none of them.
pub(crate) fn stored_declaration(
    table: &Table,
    decl: &SpecialisedIndex,
) -> Option<SpecialisedIndex> {
    let mut missing = false;
    let kind = decl.kind.map_columns(|name| match table.column(name) {
        Some(column) => column.stored.clone(),
        None => {
            missing = true;
            name.to_owned()
        }
    });
    (!missing).then(|| SpecialisedIndex {
        kind,
        ..decl.clone()
    })
}

impl Index {
    /// This index's declaration with its columns' stored names.
    fn stored_decl(&self) -> SpecialisedIndex {
        let logical = self.decl.kind.columns();
        let mut decl = self.decl.clone();
        decl.kind = self.decl.kind.map_columns(|name| {
            let at = logical.iter().position(|c| *c == name).expect("own column");
            self.columns[at].stored.clone()
        });
        decl
    }
}

/// The three queue triggers on stored table `tbl` for `indexes` (dropped
/// and recreated, so the watched columns follow the declarations), or
/// just the drops when nothing indexes it.
fn triggers(tbl: &str, indexes: Option<&[Rc<Index>]>) -> String {
    let name = |what: &str| quote(&format!("{tbl}__jazz_ix_{what}"));
    let mut sql = String::new();
    for what in ["ins", "del", "upd"] {
        sql.push_str(&format!("DROP TRIGGER IF EXISTS {};\n", name(what)));
    }
    let Some(indexes) = indexes.filter(|i| !i.is_empty()) else {
        return sql;
    };
    let mut watched: BTreeSet<String> = indexes
        .iter()
        .flat_map(|index| index.columns.iter().map(|c| c.stored.clone()))
        .collect();
    watched.insert("_state".into());
    let watched: Vec<String> = watched.iter().map(|c| quote(c)).collect();
    let on = quote(tbl);
    let table = Sql::Text(tbl.as_bytes().to_vec());
    let table = crate::values::sql_literal(Some(table)).expect("text literal");
    let enqueue = |row: &str| {
        format!("INSERT OR IGNORE INTO _jazz_ix_dirty (tbl, rid) VALUES ({table}, {row}.rid);")
    };
    sql.push_str(&format!(
        "CREATE TRIGGER {} AFTER INSERT ON {on} BEGIN {} END;\n\
         CREATE TRIGGER {} AFTER DELETE ON {on} BEGIN {} END;\n\
         CREATE TRIGGER {} AFTER UPDATE OF {} ON {on} BEGIN {} {} END;\n",
        name("ins"),
        enqueue("NEW"),
        name("del"),
        enqueue("OLD"),
        name("upd"),
        watched.join(", "),
        enqueue("OLD"),
        enqueue("NEW"),
    ));
    sql
}

// ---------------------------------------------------------------------------
// Draining and building
// ---------------------------------------------------------------------------

/// Index every queued row of `conn`'s store (`INV-IX-2`): each `rid` gets
/// its indexes' shadow rows recomputed from its current values (a missing
/// or deleted row has none), then leaves the queue. Called inside the
/// transaction that queued them.
pub(crate) async fn drain<Driver: SqlConnection>(conn: &Storage<Driver>) -> Result<(), Error> {
    let Some(maintained) = maintained(conn.key()) else {
        return Ok(());
    };
    loop {
        let batch: Vec<(String, i64)> = async {
            conn.prepare("SELECT tbl, rid FROM _jazz_ix_dirty LIMIT ?1", true)?
                .query_map([DRAIN_BATCH as i64], |r| Ok((r.get(0)?, r.get(1)?)))
                .await?
                .collect()
                .await
        }
        .await
        .map_err(storage)?;
        if batch.is_empty() {
            return Ok(());
        }
        for (tbl, rid) in &batch {
            for index in maintained.by_table.get(tbl).into_iter().flatten() {
                write_row(conn, maintained.chunks.as_deref(), index, *rid).await?;
            }
            run(
                conn,
                "DELETE FROM _jazz_ix_dirty WHERE tbl = ?1 AND rid = ?2",
                params![tbl, rid],
            )
            .await?;
        }
    }
}

/// Run `sql`, which its caller repeats, from the statement cache.
async fn run<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    sql: &str,
    params: impl crate::storage::Params,
) -> Result<(), Error> {
    conn.prepare(sql, true)
        .map_err(storage)?
        .execute(params)
        .await
        .map_err(storage)?;
    Ok(())
}

/// Whether `conn` has queued rows its indexes have not taken in yet.
pub(crate) async fn has_queued<Driver: SqlConnection>(
    conn: &Storage<Driver>,
) -> Result<bool, Error> {
    if maintained(conn.key()).is_none() {
        return Ok(false);
    }
    conn.cached_row("SELECT EXISTS (SELECT 1 FROM _jazz_ix_dirty)", [], |r| {
        r.get(0)
    })
    .await
    .map_err(storage)
}

/// Recompute `index`'s shadow rows for row `rid`.
async fn write_row<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    chunks: Option<&crate::large::Chunks>,
    index: &Index,
    rid: i64,
) -> Result<(), Error> {
    let columns: String = index
        .columns
        .iter()
        .map(|c| format!(", {}", quote(&c.stored)))
        .collect();
    let sql = format!(
        "SELECT _state{columns} FROM {} WHERE rid = ?1",
        quote(&index.stored)
    );
    let mut statement = conn.prepare(&sql, true).map_err(storage)?;
    let mut rows = statement.query([rid]).await.map_err(storage)?;
    let mut incomplete = false;
    let cells = match rows.next().await.map_err(storage)? {
        None => None,
        Some(row) => {
            let state: i64 = row.get(0).map_err(storage)?;
            if state & crate::values::STATE_DELETED != 0 {
                None
            } else {
                let mut cells = Vec::with_capacity(index.columns.len());
                for (i, column) in index.columns.iter().enumerate() {
                    let cell = row.get_ref(i + 1).map_err(storage)?;
                    match read_cell(chunks, column, cell).await? {
                        Some(cell) => cells.push(cell),
                        None => {
                            incomplete = true;
                            cells.push(Cell::Null);
                        }
                    }
                }
                Some(cells)
            }
        }
    };
    drop(rows);
    drop(statement);
    if incomplete {
        run(
            conn,
            "INSERT OR IGNORE INTO _jazz_ix_incomplete (tbl, rid) VALUES (?1, ?2)",
            params![index.stored, rid],
        )
        .await?;
    }
    index
        .kind
        .write(conn, &index.prefix, rid, cells.as_deref())
        .await
}

/// Chunks arrived on this replica: every row indexed while one of its
/// values was missing them is indexed again, by its whole value
/// (`INV-IX-1`). One still missing some is recorded again. Returns the rows
/// that are whole now, by stored table: what searches find them by changed,
/// though the rows did not.
pub(crate) async fn chunks_arrived<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
) -> Result<BTreeMap<String, BTreeSet<crate::ids::RowUuid>>, Error> {
    let mut whole = BTreeMap::<String, BTreeSet<_>>::new();
    if maintained(conn.key()).is_none() {
        return Ok(whole);
    }
    let before = incomplete(conn).await?;
    if before.is_empty() {
        return Ok(whole);
    }
    conn.scope("jazz_ix_chunks", async |conn| {
        conn.execute_batch(
            "INSERT OR IGNORE INTO _jazz_ix_dirty (tbl, rid) SELECT tbl, rid FROM _jazz_ix_incomplete; \
             DELETE FROM _jazz_ix_incomplete;",
        )
        .await
        .map_err(storage)?;
        drain(conn).await
    })
    .await?;
    let still = incomplete(conn).await?;
    for (tbl, rid) in before.difference(&still) {
        let id: Option<Vec<u8>> = conn
            .cached_row(
                &format!("SELECT id FROM {} WHERE rid = ?1", quote(tbl)),
                [*rid],
                |r| r.get(0),
            )
            .await
            .optional()
            .map_err(storage)?;
        if let Some(id) = id.and_then(|id| <[u8; 16]>::try_from(id).ok()) {
            whole
                .entry(tbl.clone())
                .or_default()
                .insert(crate::ids::RowUuid::from_bytes(id));
        }
    }
    Ok(whole)
}

/// The rows indexed without a value whose chunks are missing.
async fn incomplete<Driver: SqlConnection>(
    conn: &Storage<Driver>,
) -> Result<BTreeSet<(String, i64)>, Error> {
    async {
        conn.prepare("SELECT tbl, rid FROM _jazz_ix_incomplete", true)?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .await?
            .collect()
            .await
    }
    .await
    .map_err(storage)
}

/// A stored cell as its kind reads it: the logical value, a large value
/// read whole (SPEC 19). `None` is a large value whose chunks this replica
/// has not received yet: the row is indexed without it for now and again
/// when they arrive ([`chunks_arrived`]).
async fn read_cell(
    chunks: Option<&crate::large::Chunks>,
    column: &Column,
    cell: ValueRef<'_>,
) -> Result<Option<Cell>, Error> {
    read_whole(chunks, column, cell).await.map_or_else(
        |error| {
            if crate::large::is_missing(&error) {
                Ok(None)
            } else {
                Err(error)
            }
        },
        |cell| Ok(Some(cell)),
    )
}

async fn read_whole(
    chunks: Option<&crate::large::Chunks>,
    column: &Column,
    cell: ValueRef<'_>,
) -> Result<Cell, Error> {
    let value = match chunks {
        Some(chunks) => crate::values::column_from_sql(column, cell, chunks).await?,
        None => None,
    };
    let mut value = match value {
        Some(value) => value,
        None => {
            return Ok(match cell {
                ValueRef::Null => Cell::Null,
                ValueRef::Integer(i) => Cell::Integer(i),
                ValueRef::Real(r) => Cell::Real(r),
                ValueRef::Text(t) => Cell::Text(String::from_utf8_lossy(t).into_owned()),
                ValueRef::Blob(b) => Cell::Bytes(b.to_vec()),
            });
        }
    };
    loop {
        return Ok(match value {
            Value::Nullable(None) => Cell::Null,
            Value::Nullable(Some(inner)) => {
                value = *inner;
                continue;
            }
            Value::String(text) => Cell::Text(text),
            Value::Bytes(bytes) => Cell::Bytes(bytes),
            Value::F64(x) => Cell::Real(x),
            Value::I64(i) => Cell::Integer(i),
            Value::I32(i) => Cell::Integer(i.into()),
            Value::U8(i) => Cell::Integer(i.into()),
            Value::U16(i) => Cell::Integer(i.into()),
            Value::U32(i) => Cell::Integer(i.into()),
            _ => match cell {
                ValueRef::Blob(b) => Cell::Bytes(b.to_vec()),
                ValueRef::Text(t) => Cell::Text(String::from_utf8_lossy(t).into_owned()),
                ValueRef::Real(r) => Cell::Real(r),
                ValueRef::Integer(i) => Cell::Integer(i),
                ValueRef::Null => Cell::Null,
            },
        });
    }
}

/// The maintained indexes still building, in `(table, name)` order. One
/// recorded but not maintained here (reconcile drops those) is passed over,
/// so it holds up no other's build.
pub(crate) async fn building_indexes<Driver: SqlConnection>(
    conn: &Storage<Driver>,
) -> Result<Vec<Rc<Index>>, Error> {
    let Some(maintained) = maintained(conn.key()) else {
        return Ok(Vec::new());
    };
    let recorded: Vec<(String, String)> = async {
        conn.prepare(
            "SELECT tbl, name FROM _jazz_ix WHERE state = ?1 ORDER BY tbl, name",
            true,
        )?
        .query_map([STATE_BUILDING], |r| Ok((r.get(0)?, r.get(1)?)))
        .await?
        .collect()
        .await
    }
    .await
    .map_err(storage)?;
    Ok(recorded
        .into_iter()
        .filter_map(|(tbl, name)| {
            let indexes = maintained.by_table.get(&tbl)?;
            indexes.iter().find(|i| i.decl.name == name).cloned()
        })
        .collect())
}

/// Build `index`'s next batch, in the caller's transaction: the rows past
/// `built`, up to `build_to`, the highest `rid` stored when the build
/// started. A row written after that (a higher `rid`, a lower one, a
/// reused one) is in the queue its triggers fill, so the build ends however
/// fast rows arrive. Returns whether there was a batch to take: `false`
/// when the index records no build.
pub(crate) async fn build_batch<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    index: &Index,
) -> Result<bool, Error> {
    let Some(maintained) = maintained(conn.key()) else {
        return Ok(false);
    };
    let (tbl, name) = (&index.stored, &index.decl.name);
    let progress: Option<(i64, i64)> = conn
        .cached_row(
            "SELECT built, build_to FROM _jazz_ix WHERE tbl = ?1 AND name = ?2 AND state = ?3",
            params![tbl, name, STATE_BUILDING],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .await
        .optional()
        .map_err(storage)?;
    let Some((built, build_to)) = progress else {
        return Ok(false);
    };
    let sql = format!(
        "SELECT rid FROM {} WHERE rid > ?1 AND rid <= ?2 ORDER BY rid LIMIT ?3",
        quote(tbl)
    );
    let rids: Vec<i64> = async {
        conn.prepare(&sql, true)?
            .query_map(params![built, build_to, BUILD_BATCH as i64], |r| {
                r.get::<_, i64>(0)
            })
            .await?
            .collect()
            .await
    }
    .await
    .map_err(storage)?;
    for rid in &rids {
        write_row(conn, maintained.chunks.as_deref(), index, *rid).await?;
    }
    let last = rids.last().copied().unwrap_or(built);
    let done = rids.len() < BUILD_BATCH || last >= build_to;
    conn.execute(
        "UPDATE _jazz_ix SET built = ?3, state = ?4 WHERE tbl = ?1 AND name = ?2",
        params![
            tbl,
            name,
            last,
            if done { STATE_READY } else { STATE_BUILDING }
        ],
    )
    .await
    .map_err(storage)?;
    Ok(true)
}

/// Record how `index`'s last batch went: what [`build_errors`] reports,
/// logged when it changes rather than at every retry.
pub(crate) fn batch_ended<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    index: &Index,
    failed: Option<&Error>,
) {
    let registry = registry(conn);
    let mut registry = registry.borrow_mut();
    let key = (index.stored.clone(), index.decl.name.clone());
    let Some(error) = failed else {
        registry.build_errors.remove(&key);
        return;
    };
    let failure = (index.table.clone(), error.clone());
    let last = registry.build_errors.insert(key, failure);
    if last.is_none_or(|(_, last)| last.message != error.message) {
        tracing::warn!(
            table = %index.table,
            index = %index.decl.name,
            %error,
            "a specialised index's build failed on a batch; it is retried, and searches of it wait"
        );
    }
}

/// The indexes whose last batch failed: logical table, name and why.
pub(crate) fn build_errors<Driver: SqlConnection>(
    conn: &Storage<Driver>,
) -> Vec<(String, String, Error)> {
    let Some(registry) = registered(conn.key()) else {
        return Vec::new();
    };
    let registry = registry.borrow();
    registry
        .build_errors
        .iter()
        .map(|((_, name), (table, error))| (table.clone(), name.clone(), error.clone()))
        .collect()
}

/// Whether `index` on stored table `tbl` is built.
pub(crate) async fn is_ready<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    tbl: &str,
    index: &str,
) -> Result<bool, Error> {
    let state: Option<i64> = conn
        .cached_row(
            "SELECT state FROM _jazz_ix WHERE tbl = ?1 AND name = ?2",
            [tbl, index],
            |r| r.get(0),
        )
        .await
        .optional()
        .map_err(storage)?;
    Ok(state == Some(STATE_READY))
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

/// The query's search, if it has one: a top-level filter (validation
/// refuses it anywhere else, and more than one).
pub(crate) fn search_of(query: &Query) -> Option<&IndexSearch> {
    query.filters.iter().find_map(|predicate| match predicate {
        Predicate::Search(search) => Some(search),
        _ => None,
    })
}

/// What a compiled search reads for `ix(rid, score)`.
#[derive(Clone)]
pub(crate) enum Planned {
    /// The kind's SQL candidates, planned while compiling.
    Sql { index: Rc<Index>, op: IndexOp },
    /// Rust-scored candidates, best first: `(rid, score key)`.
    Bound(Vec<(i64, i64)>),
}

/// The maintained index `search` reads on logical table `table`, after
/// the checks only the store can make: a declared index this node does
/// not maintain is server-only.
pub(crate) fn index_for<Driver: SqlConnection>(
    conn: &Storage<Driver>,
    table: &Table,
    search: &IndexSearch,
) -> Result<Rc<Index>, Error> {
    let registry = registry(conn);
    let registry = registry.borrow();
    if let Some(index) = registry
        .by_table
        .get(&table.stored)
        .and_then(|indexes| indexes.iter().find(|i| i.decl.name == search.index))
    {
        return Ok(index.clone());
    }
    match registry
        .declared
        .get(&(table.name.clone(), search.index.clone()))
    {
        Some(decl) if decl.server_only => Err(server_only(&table.name, &search.index)),
        // Declared by the reading schema but not by this store's current
        // one (dropped since): as unknown as an index never declared.
        _ => Err(crate::values::query_error(
            crate::query::QueryError::UnknownIndex {
                table: table.name.clone(),
                index: search.index.clone(),
            },
        )),
    }
}

/// `query` with its search naming the declaration `schema` gives its index
/// (SPEC 20.4), when it names none yet; `None` when nothing changes.
pub(crate) fn with_declaration(query: &Query, schema: &Schema) -> Option<Query> {
    let search = search_of(query)?;
    if search.decl.is_some() {
        return None;
    }
    let declared = schema
        .jazz
        .tables()
        .iter()
        .find(|table| table.name == query.table)?
        .specialised_indexes
        .iter()
        .find(|index| index.name == search.index)?;
    let table = schema.tables.values().find(|t| t.name == query.table)?;
    let decl = stored_declaration(table, declared)?.declaration_hash();
    let mut query = query.clone();
    for predicate in &mut query.filters {
        if let Predicate::Search(search) = predicate {
            search.decl = Some(decl);
        }
    }
    Some(query)
}

/// A search written against another declaration of `index` than the one
/// this node maintains is refused: it is never scored differently.
pub(crate) fn check_declaration(index: &Index, search: &IndexSearch) -> Result<(), Error> {
    match search.decl {
        Some(decl) if decl != index.stored_decl().declaration_hash() => Err(typed(
            ErrorCode::Query,
            Reason::IndexDeclarationMismatch,
            format!(
                "index `{}.{}` changed: this node declares it otherwise than the query does; \
                 upgrade the app",
                index.table, index.decl.name
            ),
        )),
        _ => Ok(()),
    }
}

/// Whether a query narrows its table through a B-tree index (SPEC 20.5):
/// some top-level filter, or a conjunct of the read policy that pins a
/// column to the session or a literal, is `Eq`, `In` or a range on `id` or
/// on the leading column of a declared index (a reference's, a declared
/// column's, or a composite index's first). Decided from the schema alone,
/// so every node decides it alike, whatever plan its SQLite picks.
pub(crate) fn narrows(table: &Table, query: &Query) -> bool {
    use crate::query::Operand;
    use crate::tools::{CmpOp, PolicyExpr};
    let leading: BTreeSet<&str> = table
        .indexes
        .iter()
        .filter_map(|index| index.first().map(String::as_str))
        .chain(["id"])
        .collect();
    let column = |operand: &Operand| match operand {
        Operand::Column(column) => leading.contains(column.as_str()),
        _ => false,
    };
    let not_column = |operand: &Operand| !matches!(operand, Operand::Column(_));
    fn filter(
        predicate: &Predicate,
        column: &dyn Fn(&Operand) -> bool,
        not_column: &dyn Fn(&Operand) -> bool,
    ) -> bool {
        match predicate {
            Predicate::All(children) => children.iter().any(|p| filter(p, column, not_column)),
            Predicate::Eq(left, right)
            | Predicate::Gt(left, right)
            | Predicate::Gte(left, right)
            | Predicate::Lt(left, right)
            | Predicate::Lte(left, right) => {
                (column(left) && not_column(right)) || (column(right) && not_column(left))
            }
            Predicate::In(left, values) => column(left) && values.iter().all(not_column),
            _ => false,
        }
    }
    fn pin(policy: &PolicyExpr, leading: &BTreeSet<&str>) -> bool {
        match policy {
            PolicyExpr::And(children) => children.iter().any(|p| pin(p, leading)),
            PolicyExpr::Cmp { column, op, .. } => {
                leading.contains(column.as_str())
                    && matches!(
                        op,
                        CmpOp::Eq | CmpOp::Gt | CmpOp::Ge | CmpOp::Lt | CmpOp::Le
                    )
            }
            PolicyExpr::In { column, .. } => leading.contains(column.as_str()),
            _ => false,
        }
    }
    query
        .filters
        .iter()
        .any(|predicate| filter(predicate, &column, &not_column))
        || table
            .policy(crate::tools::Operation::Select)
            .is_some_and(|policy| pin(policy, &leading))
}

/// The order-preserving integer of a Rust score: smaller scores give
/// smaller keys, for every finite `f64` (and `-0.0` = `0.0`).
pub(crate) fn score_key(score: f64) -> i64 {
    let score = if score == 0.0 { 0.0 } else { score };
    let bits = score.to_bits() as i64;
    // Negative floats order backwards as integers: flip their magnitude.
    if bits < 0 { bits ^ i64::MAX } else { bits }
}

/// The best `k` of scored candidates by `(score, id)`.
pub(crate) fn top_k(mut scored: Vec<(f64, Vec<u8>, i64)>, k: usize) -> Vec<(i64, i64)> {
    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    scored.truncate(k);
    scored
        .into_iter()
        .map(|(score, _, rid)| (rid, score_key(score)))
        .collect()
}

/// `ix(rid, score)` over bound candidates (see [`Planned::Bound`]).
pub(crate) fn bound_cte(candidates: &[(i64, i64)], bind: &mut dyn FnMut(Sql) -> String) -> String {
    let json = serde_json::to_string(candidates).expect("integer pairs serialize");
    let mark = bind(Sql::Text(json.into_bytes()));
    format!(
        "SELECT CAST(json_extract(value, '$[0]') AS INTEGER) AS rid, \
         CAST(json_extract(value, '$[1]') AS INTEGER) AS score FROM json_each({mark})"
    )
}

/// Whether `decl` is scored in Rust (vector) rather than in SQL.
pub(crate) fn is_scored(decl: &SpecialisedIndexKind) -> bool {
    matches!(decl, SpecialisedIndexKind::Vector { .. })
}

mod geo;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod test_kind;
pub(crate) mod text;
mod vector;
