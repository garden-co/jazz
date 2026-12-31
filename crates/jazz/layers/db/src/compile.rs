//! Jazz queries, predicates, policies and relation IR compiled to SQL.
//!
//! Every boolean this module emits is two-valued (0 or 1, never NULL), so
//! `NOT` behaves like Jazz's `Not` and a missing session value can never
//! match a NULL cell by accident.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use crate::db::Pos;
use crate::db::sync::Rank;
use crate::ids::{AuthorSubject, RowUuid};
use crate::options::Error;
use crate::query::{
    ArraySubquery, ArraySubqueryRequirement, JoinTarget, Operand, OrderBy, OrderDirection,
    Predicate, Query, RecursionBound, RelationCmpOp, RelationColumnRef, RelationExpr,
    RelationKeyRef, RelationPredicate, RelationProjectExpr, RelationRowIdRef, RelationValueRef,
};
use crate::records::{Value, ValueType};
use crate::tools::{CmpOp, HistoryPolicy, Operation, PolicyExpr, PolicyValue};

use crate::values::{
    Column, STATE_AS_SENT, STATE_DELETED, STATE_NO_CONTENT, STATE_PURGED, Schema, Sql, Table,
    claim_as, claims_as, query_error, quote, to_sql, unsupported, unwrap_nullable_type,
};

mod cursor;
mod evidence;
pub(crate) mod history;

/// Inherits chains with no explicit bound unroll this deep.
pub(crate) const DEFAULT_INHERITS_DEPTH: usize = 10;
/// Fixpoint gathers carry a depth column only as a runaway guard.
const FIXPOINT_GUARD: usize = 1_000;

/// Refuse a policy comparing `session.authMode` with the removed
/// `"local-first"`: no session has it any more, and a policy published
/// before the rename must fail closed rather than quietly stop matching.
fn refuse_removed_auth_mode(path: &[String], values: &[crate::tools::Value]) -> Result<(), Error> {
    match values.iter().find_map(|value| {
        jazz_model::model::public_api::policy::removed_auth_mode_literal(path, value)
    }) {
        Some(message) => Err(Error::new(crate::options::ErrorCode::Schema, message)),
        None => Ok(()),
    }
}

/// The identity a read or write is authorized as.
#[derive(Clone, Debug, Default)]
pub struct Session {
    /// The internal authority capability: no policies apply.
    pub(crate) system: bool,
    pub(crate) issuer: Option<String>,
    pub(crate) subject: Option<String>,
    pub(crate) account: Option<uuid::Uuid>,
    /// Post-admission claims, keyed as `Db::set_identity_claims` receives them.
    pub(crate) claims: BTreeMap<String, Value>,
    /// Set when compilation read any session value: the SQL is then
    /// specific to this identity and cannot be shared across identities.
    pub(crate) used: std::cell::Cell<bool>,
}

impl Session {
    pub(crate) fn system() -> Self {
        Self {
            system: true,
            ..Self::default()
        }
    }

    pub(crate) fn for_author(author: AuthorSubject, claims: BTreeMap<String, Value>) -> Self {
        if author == AuthorSubject::SYSTEM {
            return Self {
                claims,
                ..Self::system()
            };
        }
        let (issuer, subject) = author.principal_parts();
        Self {
            system: false,
            issuer: Some(issuer),
            subject: Some(subject),
            account: author.account_id().map(|account| account.0),
            claims,
            used: Default::default(),
        }
    }

    /// `session.<path>` as a value, or `None` when the session has none
    /// (or holds an explicit null there).
    pub(crate) fn resolve(&self, path: &[String]) -> Option<Value> {
        self.resolve_raw(path).and_then(unwrap_nullable)
    }

    /// `session.<path>` as held: an explicit null claim is
    /// `Some(Nullable(None))`, a missing path `None`. Claim paths walk
    /// nested claim objects by literal segments.
    fn resolve_raw(&self, path: &[String]) -> Option<Value> {
        self.used.set(true);
        let parts: Vec<&str> = path.iter().map(String::as_str).collect();
        Some(match parts.as_slice() {
            // `session.user` is the account; `session.identity` the exact
            // login, shared by no other identity linked to the account.
            ["user"] => Value::Uuid(self.account?),
            ["identity", "subject"] => Value::String(self.subject.clone()?),
            ["identity", "issuer"] => Value::String(self.issuer.clone()?),
            // How the identity signed in, from its issuer (as Jazz derives
            // `session.authMode`).
            ["authMode"] => Value::String(
                match self.issuer.as_deref()? {
                    AuthorSubject::DEVICE_ACCOUNT_ISSUER => "device-account",
                    AuthorSubject::ANONYMOUS_ISSUER => "anonymous",
                    _ => "external",
                }
                .to_owned(),
            ),
            ["claims", _, ..] => {
                jazz_model::model::policy_claims::policy_claim_at_path(&self.claims, path)?
            }
            _ => return None,
        })
    }

    /// `session.<path> IS NULL`: an explicit null. A missing claim path is
    /// not null (it is absent); a missing user part is. `session.identity`
    /// is null exactly when the session has no login.
    fn is_null(&self, path: &[String]) -> bool {
        if let [identity] = path
            && identity == "identity"
        {
            self.used.set(true);
            return self.subject.is_none();
        }
        match self.resolve_raw(path) {
            Some(value) => unwrap_nullable(value).is_none(),
            None => path.first().map(String::as_str) != Some("claims"),
        }
    }

    /// `session.<path> IS NOT NULL`: present and not null. `session.identity`
    /// is set exactly when the session has a login.
    fn is_not_null(&self, path: &[String]) -> bool {
        if let [identity] = path
            && identity == "identity"
        {
            self.used.set(true);
            return self.subject.is_some();
        }
        self.resolve(path).is_some()
    }

    fn claim(&self, key: &str) -> Option<Value> {
        self.used.set(true);
        unwrap_nullable(self.claims.get(key)?.clone())
    }
}

fn unwrap_nullable(value: Value) -> Option<Value> {
    match value {
        Value::Nullable(None) => None,
        Value::Nullable(Some(inner)) => unwrap_nullable(*inner),
        value => Some(value),
    }
}

/// An operand ready for SQL.
enum Term {
    Sql(String),
    /// A large-capable column's cell ([`LargeColumn`]).
    Large(LargeColumn),
    /// An enum column's cell ([`EnumColumn`]).
    Enum(EnumColumn),
    /// `$createdBy.account`: the account looked up from the row's stored
    /// creator code (`cell`), and that code (`code`). Equality with a bound
    /// account seeks the codes first (see [`creator_seek`]).
    Creator {
        cell: String,
        code: String,
    },
    /// A bound value (literal, parameter, session or claim value): its
    /// placeholder and the value itself.
    Bound(String, Sql),
    /// A session or claim value the identity does not have.
    Missing,
    /// NaN: unordered against everything, SQLite cannot store it.
    NaN,
}

impl Term {
    /// The SQL of a present operand.
    fn sql(&self) -> Option<&str> {
        match self {
            Term::Sql(sql) | Term::Bound(sql, _) => Some(sql),
            Term::Large(column) => Some(&column.cell),
            Term::Enum(column) => Some(&column.cell),
            Term::Creator { cell, .. } => Some(cell),
            Term::Missing | Term::NaN => None,
        }
    }
}

/// An enum column's cell: a variant's tag (see
/// [`crate::values::EnumTags`]). A variant name it is compared with is
/// bound as its tag, so the comparison keeps the column's index and order;
/// anything else reads the cell as its name.
#[derive(Clone)]
struct EnumColumn {
    cell: String,
    tags: crate::values::ColumnTags,
    /// The column as the query's schema declares it.
    column: crate::values::Column,
}

impl EnumColumn {
    /// The cell read as its variant name.
    fn names(&self) -> Term {
        Term::Sql(self.tags.borrow().name_sql(&self.cell))
    }

    /// The cell as it orders: its rank in the query schema's declaration
    /// order, or the cell itself where that is tag order.
    fn ordered(&self) -> Option<String> {
        self.column.rank_sql(&self.cell)
    }
}

/// A large-capable column's cell. An inline cell compares as its value;
/// a chunked one (over the inline threshold, SPEC 19.5) is an INTEGER
/// that equals only itself and takes part in no range.
#[derive(Clone)]
struct LargeColumn {
    cell: String,
    table: String,
    column: String,
    /// The column's inline threshold ([`crate::large::inline_max`]).
    inline_max: usize,
}

/// The longest statement managed storage takes, in bytes: SQLite's
/// `SQLITE_LIMIT_SQL_LENGTH` there (see `durable_object_limits.rs`).
const STATEMENT_MAX: usize = 100_000;

/// SQL text plus its positional parameters.
#[derive(Clone)]
pub(crate) struct Ctx<'a> {
    schema: &'a Schema,
    /// `Some` applies read policies as this session (unless it is system).
    policy: Option<&'a Session>,
    /// Supplies `Operand::Claim` values.
    claims: &'a Session,
    binding: &'a BTreeMap<String, Value>,
    pub(crate) params: Vec<Sql>,
    /// Every table the compiled SQL reads: the invalidation dependencies.
    pub(crate) tables: BTreeSet<String>,
    /// The stored tables that may have a `_jazz_withheld` marker: their current
    /// rows leave out the rows it names, and a branch view over a base
    /// masks base rows it names too. Other tables read as if it did not
    /// exist.
    withheld: Rc<BTreeSet<String>>,
    /// Whether `_jazz_withheld` has its markers' position column `at`
    /// (see `sync::WITHHELD_DDL`); without it no marker has a position.
    withheld_positioned: bool,
    /// The branch view every branched table is read through.
    view: Option<View>,
    /// An as-of cut every table is read through.
    cut: Option<Cut>,
    /// The cut is a replica's last server seq: the read leaves out its
    /// pending local versions (which history reads do anyway).
    settled_only: bool,
    /// The authority's node, whose own commits history reads name by their
    /// seq; `None` on a replica, which lists only versions whose
    /// transaction it knows.
    history_origin: Option<[u8; 16]>,
    /// How many of a write check's grounded rows (see [`Cut::overlay`])
    /// the compiled SQL reads, summed over every table reference.
    pub(crate) overlaid_rows: usize,
    /// The stored tables a write check reads through its cut's overlay.
    pub(crate) overlay_tables: BTreeSet<String>,
    /// A relation policy keyed only by the row id runs once for the whole
    /// statement, as an `IN` list (`exists_rel`): set for reads not
    /// narrowed to listed rows. A per-row `EXISTS` costs every row its own
    /// subquery but seeks by the key, so a write check or a recheck of a few
    /// rows keeps it rather than listing every row the policy grants.
    lift_row_keys: bool,
    next_alias: usize,
    /// The namespace for table identities under the governing policy schema.
    namespace: Option<[u8; 16]>,
    /// How many table identities this compile could not bind. A `NOT`
    /// whose operand counted one is false: an unknown identity grants
    /// nothing, whichever way it is compared.
    unknown_identities: usize,
    /// Compiling a table's policy for an `InheritsFrom`: one inside it is
    /// refused rather than followed (it could recurse without end). A
    /// deployment refuses such a policy first (`check_deployable_policies`).
    in_inherits_from: bool,
    /// Tracing a relation policy's evidence ([`evidence::EvidenceScan`]):
    /// the relation's scans read the versions it names, not the view.
    evidence_scan: Option<evidence::EvidenceScan>,
    /// Compiling a history rule (SPEC 7.6) for the version at this alias:
    /// [`PolicyExpr::SelfRead`] and [`PolicyExpr::AtVersion`] are allowed
    /// only then.
    history_version: Option<String>,
    /// Compiling a `past` condition ([`PolicyExpr::AtVersion`]): the
    /// cut's position is this SQL expression of the version, not a bound
    /// value (see [`Ctx::at_version`]).
    cut_seq_sql: Option<String>,
    /// Compiling a `past` condition: no other may nest in it.
    in_past: bool,
    /// Whether rules read past rows in the forms that take less work: those
    /// changed since a snapshot made once per statement ([`past_once`]), and
    /// a row's parents by their id ([`Ctx::past_by_id`]).
    past_once: bool,
    /// Whether the storage takes no longer statements than managed storage
    /// ([`STATEMENT_MAX`]), so that one may have to be compiled in another
    /// form. Assumed until [`Ctx::with_short_statements`] says otherwise.
    short_statements: bool,
    /// Compiling a policy or a version's history gate (see
    /// [`Ctx::history_gate`]): the rows its conditions read are
    /// evidence, not gated by a history rule.
    in_history_gate: bool,
    /// Pins of the root row's columns: `(column SQL, placeholder)` for each
    /// top-level `column IS literal` filter of a plain read (see
    /// [`Ctx::pinned_term`]). Recorded while `capture_pins` is set.
    pins: Vec<(String, String)>,
    capture_pins: bool,
    /// Whether the root read policy is compiling with `pins` in force.
    pinning: bool,
    /// Whether a plain read pins its root policy at all (off for the
    /// differential tests' reference compile).
    hoist_pins: bool,
}

/// How a read checks permission to return versions at its cut.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum CutKind {
    /// Internal cuts such as a transaction overlay gate only superseded versions.
    #[default]
    Snapshot,
    /// Explicit as_of and snapshot reads check every version they return.
    AsOf,
    /// Reconstruct the reader's prior result for resume or comparison only.
    PriorResult,
    /// A replica's own read as of the position its upstream settled it
    /// through (`Store::visible_read`). Checked as a `Snapshot`, but the
    /// app asked for the current result: a history read lists the versions
    /// in the cut, where it refuses the others.
    Settled,
}

/// A frozen snapshot: every version at or before position `seq`, plus the
/// open transaction's own staged writes (written at `own`), plus the
/// versions written by the individual commits in `extra` (a replica's own
/// writes that were not yet in `seq` when the snapshot was taken). `own`
/// and each of `extra` name a pending version by its writer too, as two
/// writers' pending versions can share a position.
#[derive(Clone, Debug, Default)]
pub struct Cut {
    pub(crate) seq: Pos,
    pub(crate) own: Rank,
    pub(crate) extra: Vec<Rank>,
    /// Every unsettled version is in the cut too: a live query reading as
    /// of its subscription's settled position still shows this replica's
    /// own pending writes, which no server position covers.
    pub(crate) unsettled: bool,
    /// A write check's evidence (SPEC 7, WITH CHECK): which of the
    /// versions at `own` are overlaid. `None` overlays them all.
    pub(crate) overlay: Option<Overlay>,
    /// A write check's unit's fresh inserts, by stored table: the rows
    /// [`PolicyExpr::InsertedByThisTransaction`] holds for. Empty outside a
    /// write check.
    pub(crate) inserted: std::sync::Arc<UnitInserts>,
    pub(crate) kind: CutKind,
}

/// Longest conditions (filters, policy) a windowed read through a cut
/// repeats in each arm of its ordered merge (see `compile_shape`): a
/// longer one is read through the cut's `UNION ALL` as a whole, which
/// states them once, so the statement stays well inside the hosts' limit
/// on its text (100 kB on Durable Objects).
const MERGED_CUT_CONDITIONS_MAX: usize = 16 * 1024;

/// A table's rows as of a cut, as two arms ([`Ctx::cut_arms`]).
struct CutArms {
    /// The condition (on the unaliased current table) under which a
    /// current row is read as it is.
    visible: String,
    /// The `SELECT` of the history images that stand in for rows changed
    /// since the cut, with the current table's columns.
    history: String,
}

/// A write check's unit's fresh inserts: those its batch staged before it,
/// shared with the batch rather than copied, and the checked write's own.
/// Kept apart so a stage costs the same however many inserts came before it.
/// Outside a write check both are empty, and `staged` allocates nothing.
#[derive(Clone, Debug, Default)]
pub struct UnitInserts {
    pub(crate) staged: Option<std::sync::Arc<InsertedRows>>,
    pub(crate) own: InsertedRows,
}

impl UnitInserts {
    /// The unit's fresh inserts into stored table `stored`.
    fn rows(&self, stored: &str) -> BTreeSet<&([u8; 16], Vec<u8>)> {
        self.staged
            .as_ref()
            .and_then(|staged| staged.get(stored))
            .into_iter()
            .chain(self.own.get(stored))
            .flatten()
            .collect()
    }
}

/// A unit's fresh inserts, by stored table: each row by its id and branch
/// key, so a row with the same id on another branch is not one of them.
pub type InsertedRows = BTreeMap<String, BTreeSet<([u8; 16], Vec<u8>)>>;

/// The versions at a write check's `own` that its policy sees (SPEC 7);
/// every other row the unit wrote reads as committed.
#[derive(Clone, Debug)]
pub enum Overlay {
    /// The live rows grounded so far, by stored table.
    Grounded(std::sync::Arc<BTreeMap<String, BTreeSet<[u8; 16]>>>),
    /// Every live row but `row` in branch `key` of stored table `table`:
    /// the unit's post-state, without the row under check.
    Except {
        table: String,
        row: [u8; 16],
        key: Vec<u8>,
    },
}

impl Cut {
    pub(crate) fn at(seq: Pos) -> Self {
        Self {
            seq,
            ..Self::default()
        }
    }

    pub(crate) fn as_of(seq: Pos) -> Self {
        Self {
            kind: CutKind::AsOf,
            ..Self::at(seq)
        }
    }

    fn gates_history(&self) -> bool {
        match self.kind {
            CutKind::AsOf => true,
            CutKind::Snapshot | CutKind::Settled => self.seq != Pos::SETTLED,
            CutKind::PriorResult => false,
        }
    }

    /// Whether version `at` is in the cut. A version whose writer is not
    /// known matches a named one by position alone.
    pub(crate) fn sees(&self, at: Rank) -> bool {
        let named = |v: &Rank| v.0 == at.0 && (v.1.is_none() || at.1.is_none() || v.1 == at.1);
        at.0 <= self.seq
            || named(&self.own)
            || self.extra.iter().any(named)
            || (self.unsettled && !at.0.accepted())
    }
}

/// A head branch, optionally composed over a base branch that is live or
/// frozen at `base_cut`.
#[derive(Clone, Debug)]
pub struct View {
    pub(crate) head: crate::protocol::BranchSelector,
    pub(crate) base: Option<crate::protocol::BranchSelector>,
    pub(crate) base_cut: Option<Cut>,
}

/// How to read one cell of one row.
#[derive(Clone, Debug)]
pub struct CellRead {
    pub(crate) sql: String,
    pub(crate) params: Vec<Sql>,
    pub(crate) ty: ValueType,
    pub(crate) tags: Option<crate::values::ColumnTags>,
}

/// The most columns a batched relation statement returns: Durable Object
/// SQLite's `SQLITE_LIMIT_COLUMN` (see `durable_object_limits.rs`).
const BATCH_COLUMNS_MAX: usize = 100;

/// Whose children [`Ctx::children`] reads: one parent's, or a batch's.
#[derive(Clone)]
enum Parents<'p> {
    One(&'p Value),
    Batch { parents: Sql, blobs: bool },
}

/// A compiled root query.
#[derive(Clone)]
pub struct Compiled {
    pub(crate) sql: String,
    pub(crate) params: Vec<Sql>,
    /// Each projected cell: its name, its type and, for an enum column, the
    /// tags it holds.
    pub(crate) projection: Vec<Projected>,
    pub(crate) tables: BTreeSet<String>,
    /// Rows are aggregate groups: column 0 is the group key, hashed to an id.
    pub(crate) aggregate: bool,
    /// Joined source row ids each row carries after its root's id, seq and
    /// deletion flag (a flat join's occurrence; 0 otherwise).
    pub(crate) joined: usize,
    /// Each row carries its root's version (a history read's
    /// `$transactionId`) after its id, seq and deletion flag, as a flat
    /// join does: a history row's occurrence is its version.
    pub(crate) versioned: bool,
    /// Rows are union rows: column 3 is the arm's label.
    pub(crate) union: bool,
    /// Each row carries its version's writer (`_writer`) after its projected
    /// cells: two writers' pending versions of a row can share a position.
    pub(crate) writer: bool,
    /// The part each projected column is read in, if only a part
    /// (SPEC 19.12); empty when none is.
    pub(crate) partial: Vec<Option<crate::query::Part>>,
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static HOIST_PINS: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    static PAST_ONCE: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

/// Whether reads compiled on this thread pin their root read policy to
/// their filters (`Ctx::pinned_term`). On by default; the differential
/// tests turn it off for the reference result.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn set_hoist_pinned_policies(on: bool) {
    HOIST_PINS.with(|cell| cell.set(on));
}

#[cfg(any(test, feature = "testing"))]
fn hoist_pins() -> bool {
    HOIST_PINS.with(std::cell::Cell::get)
}

#[cfg(not(any(test, feature = "testing")))]
fn hoist_pins() -> bool {
    true
}

/// Whether rules compiled on this thread make the rows changed since a
/// snapshot once per statement ([`past_once`]). On by default; the
/// differential tests turn it off for the reference result.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn set_past_rows_once(on: bool) {
    PAST_ONCE.with(|cell| cell.set(on));
}

#[cfg(any(test, feature = "testing"))]
fn past_rows_once() -> bool {
    PAST_ONCE.with(std::cell::Cell::get)
}

#[cfg(not(any(test, feature = "testing")))]
fn past_rows_once() -> bool {
    true
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static LEFT_OUT: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    static LEFT_OUT_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PAST_FORMS: std::cell::Cell<[usize; 3]> = const { std::cell::Cell::new([0; 3]) };
    static COMPILED_AGAIN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Leaves out one of the columns each rule compiled on this thread reads of
/// past rows, the `nth` around: the read must then fail or show the same.
/// Returns how often one was left out since the last call.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn leave_out_past_column(nth: Option<usize>) -> usize {
    LEFT_OUT.set(nth);
    LEFT_OUT_COUNT.replace(0)
}

/// How often a rule read a table as of a snapshot on this thread since the
/// last call: with the rows changed since made once, with rows found by their
/// id, and as before both.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn take_past_forms() -> [usize; 3] {
    PAST_FORMS.replace([0; 3])
}

/// How many statements were compiled again because they were too long
/// ([`Ctx::within_length`]) on this thread since the last call.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn take_compiled_again() -> usize {
    COMPILED_AGAIN.replace(0)
}

/// `read` less the column [`leave_out_past_column`] names, once no condition
/// names a column without an alias (in a nested `SELECT`, it may be its own).
#[cfg(any(test, feature = "testing"))]
fn past_columns_for_test<'t>(mut read: Vec<&'t Column>, conditions: &[&str]) -> Vec<&'t Column> {
    for sql in conditions {
        assert_eq!(bare_column(sql), None, "without an alias in {sql}");
    }
    if let Some(nth) = LEFT_OUT.get().filter(|_| !read.is_empty()) {
        read.remove(nth % read.len());
        LEFT_OUT_COUNT.set(LEFT_OUT_COUNT.get() + 1);
    }
    read
}

/// The first quoted name in `sql` with nothing before it that says whose it
/// is, outside nested `SELECT`s.
#[cfg(any(test, feature = "testing"))]
fn bare_column(sql: &str) -> Option<&str> {
    let bytes = sql.as_bytes();
    // Per open parenthesis, whether it or one around it holds a `SELECT`.
    let mut nested = vec![false];
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            quote @ (b'\'' | b'"') => {
                let end = at + 1 + sql[at + 1..].find(char::from(quote))?;
                let own = at > 0 && bytes[at - 1] == b'.';
                if quote == b'"' && !own && !nested[nested.len() - 1] {
                    return Some(&sql[at..=end]);
                }
                at = end;
            }
            b'(' => {
                let select = ["SELECT ", "WITH "]
                    .iter()
                    .any(|word| sql[at + 1..].starts_with(word));
                nested.push(select || nested[nested.len() - 1]);
            }
            b')' if nested.len() > 1 => {
                nested.pop();
            }
            _ => {}
        }
        at += 1;
    }
    None
}

impl<'a> Ctx<'a> {
    pub(crate) fn new(
        schema: &'a Schema,
        policy: Option<&'a Session>,
        claims: &'a Session,
        binding: &'a BTreeMap<String, Value>,
    ) -> Self {
        Self {
            schema,
            policy: policy.filter(|session| !session.system),
            claims,
            binding,
            params: Vec::new(),
            tables: BTreeSet::new(),
            withheld: Rc::default(),
            withheld_positioned: true,
            view: None,
            cut: None,
            settled_only: false,
            history_origin: None,
            overlaid_rows: 0,
            overlay_tables: BTreeSet::new(),
            lift_row_keys: false,
            next_alias: 0,
            namespace: None,
            in_inherits_from: false,
            evidence_scan: None,
            history_version: None,
            cut_seq_sql: None,
            in_past: false,
            past_once: past_rows_once(),
            short_statements: true,
            in_history_gate: false,
            unknown_identities: 0,
            pins: Vec::new(),
            capture_pins: false,
            pinning: false,
            hoist_pins: hoist_pins(),
        }
    }

    /// `on`: the storage has managed storage's limit on a statement's length.
    pub(crate) fn with_short_statements(mut self, on: bool) -> Self {
        self.short_statements = on;
        self
    }

    pub(crate) fn with_namespace(mut self, namespace: Option<[u8; 16]>) -> Self {
        self.namespace = namespace;
        self
    }

    pub(crate) fn with_history_origin(mut self, origin: Option<[u8; 16]>) -> Self {
        self.history_origin = origin;
        self
    }

    pub(crate) fn with_view(mut self, view: Option<View>) -> Self {
        self.view = view;
        self
    }

    pub(crate) fn with_withheld(
        mut self,
        withheld: Rc<BTreeSet<String>>,
        positioned: bool,
    ) -> Self {
        self.withheld = withheld;
        self.withheld_positioned = positioned;
        self
    }

    /// Read as of `cut`. Without one, `settled_only` leaves out a replica's
    /// pending local versions, reading as of its last server seq.
    pub(crate) fn with_cut(mut self, cut: Option<Cut>, settled_only: bool) -> Self {
        match cut {
            Some(cut) => self.cut = Some(cut),
            None if settled_only => {
                self.cut = Some(Cut::at(Pos::SETTLED));
                self.settled_only = true;
            }
            None => {}
        }
        self
    }

    /// A table's rows, as of the cut when there is one. Current rows written
    /// at or before the cut (or by the transaction itself) are visible as
    /// they are; for rows changed since, the newest superseded image at or
    /// before the cut stands in. Rows created after the cut have neither.
    fn rows(&mut self, table: &Table, columns: &str) -> String {
        self.rows_at(table, columns, self.cut.clone(), None)
    }

    fn rows_at(
        &mut self,
        table: &Table,
        columns: &str,
        cut: Option<Cut>,
        judging: Option<&[&Column]>,
    ) -> String {
        let name = quote(&table.stored);
        match self.cut_arms(table, columns, cut, judging, false) {
            None => self.unwithheld(table, name),
            Some(CutArms { visible, history }) => {
                format!("(SELECT {columns} FROM {name} WHERE {visible} UNION ALL {history})")
            }
        }
    }

    /// The two arms of a table's rows as of `cut` ([`Ctx::rows`]): the
    /// condition a current row meets to be read as it is, and the `SELECT`
    /// of the history images standing in for rows changed since. `None`
    /// without a cut, when the table is read as it is. `judging` names the
    /// stored columns in `columns` when a rule reads the rows
    /// ([`Ctx::rule_source`]). `by_id` when one row is looked up at a time
    /// ([`Ctx::past_by_id`]).
    fn cut_arms(
        &mut self,
        table: &Table,
        columns: &str,
        cut: Option<Cut>,
        judging: Option<&[&Column]>,
        by_id: bool,
    ) -> Option<CutArms> {
        let name = quote(&table.stored);
        let cut = cut?;
        let seq = match &self.cut_seq_sql {
            Some(seq) => seq.clone(),
            None => self.bind(Sql::Integer(cut.seq.t())),
        };
        let history = quote(&format!("{}__h", table.stored));
        // A named version: at its position, and for a pending one by its
        // writer too (`_writer`), in the current table or in history.
        let mut named = |version: &Rank, current: &str| -> (String, String) {
            let t = self.bind(Sql::Integer(version.0.t()));
            match version.1.filter(|_| !version.0.accepted()) {
                None => (format!("{current}_clock = {t}"), format!("h2._clock = {t}")),
                Some((node, tx)) => {
                    let w = self.bind(Sql::Blob(crate::db::sync::writer_bytes(node, tx)));
                    (
                        format!("({current}_clock = {t} AND {current}_writer = {w})"),
                        format!("(h2._clock = {t} AND h2._writer = {w})"),
                    )
                }
            }
        };
        let (own, h_own) = named(&cut.own, "");
        let (c_own, _) = named(&cut.own, "c.");
        let mut extra_here = Vec::new();
        let mut extra_c = Vec::new();
        let mut extra_h = Vec::new();
        // A client's snapshot names each of its unsettled commits, as many
        // as it has writes to send.
        if cut.extra.len() > BOUND_LIST_MAX {
            let listed = NamedVersions::of(&cut.extra);
            let accepted = self.bind(listed.accepted);
            let pending = self.bind(listed.pending);
            extra_here.push(NamedVersions::condition("", &accepted, &pending));
            extra_c.push(NamedVersions::condition("c.", &accepted, &pending));
            extra_h.push(NamedVersions::condition("h2.", &accepted, &pending));
        } else {
            for version in &cut.extra {
                let (here, h) = named(version, "");
                let (c, _) = named(version, "c.");
                extra_here.push(here);
                extra_c.push(c);
                extra_h.push(h);
            }
        }
        // The versions at `own` that are overlaid: all of them, or for a
        // write check the unit's grounded live rows.
        if cut.overlay.is_some() {
            self.overlay_tables.insert(table.stored.clone());
        }
        let (overlaid_here, overlaid_c) = match &cut.overlay {
            None => (format!("({own})"), format!("({c_own})")),
            Some(Overlay::Grounded(grounded)) => {
                match grounded.get(&table.stored).filter(|ids| !ids.is_empty()) {
                    None => ("0".to_owned(), "0".to_owned()),
                    Some(ids) => {
                        self.overlaid_rows += ids.len();
                        // A long chain grounds many rows: past a few, the
                        // ids bind as one JSON array (Durable Object SQLite
                        // caps a statement at 100 parameters).
                        let ids = if ids.len() > BOUND_LIST_MAX {
                            let array = self.bind(json_ids(ids.iter().map(|id| id.as_slice())));
                            format!("SELECT unhex(value) FROM json_each({array})")
                        } else {
                            ids.iter()
                                .map(|id| self.bind(Sql::Blob(id.to_vec())))
                                .collect::<Vec<_>>()
                                .join(", ")
                        };
                        (
                            format!("({own} AND (_state & {STATE_DELETED}) = 0 AND id IN ({ids}))"),
                            format!(
                                "({c_own} AND (c._state & {STATE_DELETED}) = 0 AND c.id IN ({ids}))"
                            ),
                        )
                    }
                }
            }
            // No id list: SQLite reaches the overlaid rows through the
            // policy's correlated keys, as it does committed ones.
            Some(Overlay::Except {
                table: except,
                row,
                key,
            }) if *except == table.stored => {
                let row = self.bind(Sql::Blob(row.to_vec()));
                let key = self.bind(Sql::Blob(key.clone()));
                (
                    format!(
                        "({own} AND (_state & {STATE_DELETED}) = 0 AND (id <> {row} OR _branch <> {key}))"
                    ),
                    format!(
                        "({c_own} AND (c._state & {STATE_DELETED}) = 0 AND (c.id <> {row} OR c._branch <> {key}))"
                    ),
                )
            }
            Some(Overlay::Except { .. }) => (
                format!("({own} AND (_state & {STATE_DELETED}) = 0)"),
                format!("({c_own} AND (c._state & {STATE_DELETED}) = 0)"),
            ),
        };
        let mut visible = vec![format!("_clock <= {seq}"), overlaid_here];
        let mut h_visible = vec![format!("h2._clock <= {seq}")];
        let mut newer = vec![format!("c._clock > {seq}"), format!("NOT {overlaid_c}")];
        // The open unit's own version superseded at its position by another
        // writer's is read from history, when every own version is overlaid.
        if cut.overlay.is_none() && cut.own.1.is_some() {
            h_visible.push(h_own);
        }
        visible.extend(extra_here);
        h_visible.extend(extra_h);
        newer.extend(extra_c.iter().map(|c| format!("NOT {c}")));
        // An unsettled current version is newer than every accepted one:
        // it shows as it is, and only accepted rows past the cut fall back
        // to their history.
        if cut.unsettled {
            let unsettled = crate::db::sync::band_start(crate::db::sync::PENDING);
            visible.push(format!("_clock >= {unsettled}"));
            newer.push(format!("c._clock < {unsettled}"));
        }
        let (visible, newer) = (or(&visible), and(&newer));
        // Both arms must let SQLite search by a correlated predicate (a
        // policy EXISTS's `m.band = a.band`), or every read through a cut
        // scans the whole table (#4298). History rows have no `rid`, and its
        // stand-in needs `rid`'s INTEGER affinity: a bare NULL has none, and
        // arms that differ in a column's affinity are not flattened, so the
        // predicate stays outside them. The history arm starts from the
        // current rows changed since the cut (`_clock` is indexed; CROSS JOIN
        // keeps that order) rather than scanning every history row for a
        // column the history table has no index on.
        let of = |row: &str, visible: &str| {
            format!(
                "SELECT h2._clock, h2._writer FROM {history} AS h2 \
                 WHERE h2.id = {row}.id AND h2._branch = {row}._branch AND (h2._state & {STATE_AS_SENT}) = 0 AND {visible}"
            )
        };
        const NEWEST: &str = "ORDER BY h2._clock DESC, h2._writer DESC LIMIT 1";
        // Reached by its id or made once, a row's version is found from the
        // current row and sought by the whole key. Found from each of its
        // history rows, a row that changed often would have all its versions
        // gone through, for each of them. So it would where one condition takes
        // both the versions up to the cut and named ones, which are sought
        // apart.
        let once = judging.filter(|_| self.reads_past_once(&cut));
        let sought = by_id || once.is_some();
        let version = match h_visible.split_first() {
            Some((settled, named)) if sought && !named.is_empty() => format!(
                "SELECT * FROM ({} {NEWEST}) UNION ALL {} ORDER BY 1 DESC, 2 DESC LIMIT 1",
                of("c", settled),
                of("c", &or(named))
            ),
            _ => format!(
                "{} {NEWEST}",
                of(if sought { "c" } else { "h" }, &or(&h_visible))
            ),
        };
        let images = |columns: &str| {
            format!(
                "SELECT {columns} FROM {name} AS c \
                 CROSS JOIN {history} AS h ON c.id = h.id AND c._branch = h._branch WHERE {newer} \
                 AND (h._clock, h._writer) = ({version})"
            )
        };
        let history = match once {
            Some(read) => past_once(table, read, &seq, images),
            None => {
                let h_columns = columns
                    .replace("rid, ", "")
                    .split(", ")
                    .map(|c| format!("h.{c}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                images(&format!("CAST(NULL AS INTEGER), {h_columns}"))
            }
        };
        Some(CutArms { visible, history })
    }

    /// Whether a rule makes the images of rows changed since `cut` once per
    /// statement ([`past_once`]): the position of a snapshot, or of a
    /// reader's prior result, is the same for every row judged, where a
    /// `past` condition's is each version's own.
    fn reads_past_once(&self, cut: &Cut) -> bool {
        matches!(cut.kind, CutKind::AsOf | CutKind::PriorResult)
            && self.cut_seq_sql.is_none()
            && self.past_once
    }

    /// The columns a cut or a branch view lists of `table`: its own, as a
    /// schema view reads its own columns of the physical (unioned) table,
    /// then [`Ctx::governing_columns`].
    fn source_columns(&self, table: &Table) -> String {
        let governing = self.governing_columns(table);
        column_list(&table.stored().chain(governing).collect::<Vec<_>>())
    }

    /// The columns of `table` only the version its policies come from has:
    /// a rule names that version's columns, whichever the reader knows.
    fn governing_columns(&self, table: &Table) -> Vec<&'a crate::values::Column> {
        let governing = self.schema.policies_from.as_deref();
        let governing = governing.and_then(|schema| schema.by_stored(&table.stored));
        governing
            .into_iter()
            .flat_map(Table::stored)
            .filter(|column| table.stored().all(|own| own.stored != column.stored))
            .collect()
    }

    /// The arms of a plain read's root rows through a cut, when its window
    /// is better read by merging them in order (see `compile_shape`): a
    /// limited read of a table read through the cut alone, with no branch
    /// view over it.
    fn merged_cut_read(&mut self, query: &Query, table: &Table) -> Option<CutArms> {
        if query.limit.is_none() || (self.view.is_some() && !table.branch_by.is_empty()) {
            return None;
        }
        let columns = self.source_columns(table);
        let cut = self.cut.clone();
        self.cut_arms(table, &columns, cut, None, false)
    }

    /// Whether [`Ctx::source`] reads `table`'s stored table itself, not
    /// a branch view or a cut over it.
    fn reads_table_directly(&self, table: &Table) -> bool {
        self.cut.is_none()
            && (self.view.is_none() || table.branch_by.is_empty())
            && !self.withholds(table)
    }

    /// Whether this replica holds a withheld marker of a row of `table`.
    fn withholds(&self, table: &Table) -> bool {
        self.withheld.contains(&table.stored)
    }

    /// `table`'s current rows as `name` reads them, less the rows this
    /// replica holds a withheld marker of: a version of the row it may not
    /// read is newer (a history read listed the row's older versions, kept
    /// here as its current row so history reads still find it).
    fn unwithheld(&mut self, table: &Table, name: String) -> String {
        if !self.withholds(table) {
            return name;
        }
        let tbl = self.bind(Sql::Text(table.stored.clone().into_bytes()));
        format!(
            "(SELECT * FROM {name} AS u WHERE NOT EXISTS (SELECT 1 FROM _jazz_withheld AS w \
             WHERE w.tbl = {tbl} AND w.id = u.id AND w._branch = u._branch))"
        )
    }

    /// The SQL source a table is read from. Under a branch view a branched
    /// table is its effective rows: head rows (tombstones included, so they
    /// mask), then base rows the head does not override. Filters, policies,
    /// ordering and windows all apply after this masking.
    pub(crate) fn source(&mut self, table: &Table) -> Result<String, Error> {
        self.source_of(table, None)
    }

    /// [`Ctx::source`] for a rule that reads `table` at `alias` for each row
    /// it judges, `conditions` being all the SQL that names the alias. When
    /// the rows changed since a cut are kept for the statement
    /// ([`past_once`]), only the columns those conditions name are read.
    fn rule_source(
        &mut self,
        table: &Table,
        alias: &str,
        conditions: &[&str],
    ) -> Result<String, Error> {
        if !self.keeps_past_rows() {
            self.count_form(2);
            return self.source(table);
        }
        self.count_form(0);
        let read = self.columns_named(table, alias, conditions);
        self.source_of(table, Some(&read))
    }

    /// Counts a rule's read of a table as of a snapshot ([`take_past_forms`]).
    fn count_form(&self, form: usize) {
        #[cfg(any(test, feature = "testing"))]
        if self.cut_seq_sql.is_none()
            && self
                .cut
                .as_ref()
                .is_some_and(|cut| cut.kind == CutKind::AsOf)
        {
            let mut forms = PAST_FORMS.get();
            forms[form] += 1;
            PAST_FORMS.set(forms);
        }
        #[cfg(not(any(test, feature = "testing")))]
        let _ = form;
    }

    /// The stored columns of `table` that `conditions` name at `alias`.
    fn columns_named<'t>(
        &self,
        table: &'t Table,
        alias: &str,
        conditions: &[&str],
    ) -> Vec<&'t Column> {
        // A condition must name a column at the alias: one left out here is
        // then an error, where a bare name could mean another table's column.
        let read = table
            .stored()
            .filter(|column| {
                let named = format!("{alias}.{}", quote(&column.stored));
                conditions.iter().any(|sql| sql.contains(&named))
            })
            .collect::<Vec<_>>();
        #[cfg(any(test, feature = "testing"))]
        let read = past_columns_for_test(read, conditions);
        read
    }

    /// Whether [`Ctx::rule_source`] keeps the rows changed since the cut.
    fn keeps_past_rows(&self) -> bool {
        self.cut
            .as_ref()
            .is_some_and(|cut| self.reads_past_once(cut))
    }

    /// `judging`: the stored columns a rule reads, if one does.
    fn source_of(&mut self, table: &Table, judging: Option<&[&Column]>) -> Result<String, Error> {
        // Explicit columns: a schema view reads its own columns of the
        // physical (unioned) table. A rule's are its own version's already.
        let (stored, governing) = match judging {
            Some(read) => (read.to_vec(), Vec::new()),
            None => (table.stored().collect(), self.governing_columns(table)),
        };
        let columns = column_list(&[&stored[..], &governing].concat());
        let view = self.view.clone().filter(|_| !table.branch_by.is_empty());
        let Some(view) = view else {
            return Ok(self.rows_at(table, &columns, self.cut.clone(), judging));
        };
        let head = self.bind(Sql::Blob(table.selector_key(&view.head)?));
        let rows = self.rows_at(table, &columns, self.cut.clone(), judging);
        Ok(match view.base {
            None => format!("(SELECT {columns} FROM {rows} WHERE _branch = {head})"),
            Some(base) => {
                // Inherited rows are read as head rows: their branch key and
                // branch columns are the head's, so predicates, policies and
                // projections see one effective branch.
                let head_cells = table.selector_cells(&view.head)?;
                let mut inherited = format!("m.rid, m.id, {head}, m._clock, m._writer, m._state");
                for column in &stored {
                    match head_cells.get(&column.name) {
                        Some(value) => {
                            let term = match column.cell_sql(value)? {
                                Some(sql) => self.bind(sql),
                                None => "NULL".to_owned(),
                            };
                            inherited.push_str(&format!(", {term}"));
                        }
                        None => inherited.push_str(&format!(", m.{}", quote(&column.stored))),
                    }
                }
                // The reader's selectors name no branch column it doesn't
                // know: head and base rows both have its default.
                for column in governing {
                    inherited.push_str(&format!(", m.{}", quote(&column.stored)));
                }
                let base = self.bind(Sql::Blob(table.selector_key(&base)?));
                // Gate inherited versions before projecting them onto the
                // head key. For as_of, gate the head here too, keeping the
                // masking lookup below independent of either permission.
                let as_of = self
                    .cut
                    .as_ref()
                    .is_some_and(|cut| cut.kind == CutKind::AsOf);
                let past_base =
                    view.base_cut.is_some() || self.cut.as_ref().is_some_and(Cut::gates_history);
                let history_gate = match self.policy {
                    Some(session) if past_base && !session.system && !self.in_history_gate => self
                        .history_gate(table, "m", session)?
                        .map_or_else(String::new, |gate| format!(" AND {gate}")),
                    _ => String::new(),
                };
                let head_gate = if as_of { history_gate.as_str() } else { "" };
                let base_cut = view.base_cut.clone().or_else(|| self.cut.clone());
                let base_rows = self.rows_at(table, &columns, base_cut, judging);
                let head_rows = self.rows_at(table, &columns, self.cut.clone(), judging);
                // A head version this reader may not read still overrides
                // the base's row: the replica holds a marker of it.
                let withheld = if self.withholds(table) {
                    let name = self.bind(Sql::Text(table.stored.clone().into_bytes()));
                    format!(
                        " AND NOT EXISTS (SELECT 1 FROM _jazz_withheld AS w \
                         WHERE w.tbl = {name} AND w.id = m.id AND w._branch = {head})"
                    )
                } else {
                    String::new()
                };
                format!(
                    "(SELECT {columns} FROM {rows} AS m WHERE _branch = {head}{head_gate} UNION ALL SELECT {inherited} \
                     FROM {base_rows} AS m WHERE m._branch = {base} AND NOT EXISTS (SELECT 1 FROM {head_rows} AS x \
                     WHERE x.id = m.id AND x._branch = {head}){withheld}{history_gate})"
                )
            }
        })
    }

    fn alias(&mut self, prefix: &str) -> String {
        self.next_alias += 1;
        format!("{prefix}{}", self.next_alias)
    }

    fn bind(&mut self, value: Sql) -> String {
        self.params.push(value);
        format!("?{}", self.params.len())
    }

    /// Drops the values bound last that `sql` names nowhere. A comparison
    /// with a claim the session lacks compiles to `0`, and the literal it was
    /// bound with stays in `params`. SQLite counts a statement's parameters up
    /// to the highest it names, so such a literal bound last is one too many,
    /// and the statement is refused.
    pub(crate) fn drop_unnamed(sql: &str, params: &mut Vec<Sql>) {
        while !params.is_empty() && !sql.contains(&format!("?{}", params.len())) {
            params.pop();
        }
    }

    fn value_term(&mut self, value: &Value) -> Result<Term, Error> {
        Ok(match to_sql(value)? {
            None => Term::NaN,
            Some(sql) => Term::Bound(self.bind(sql.clone()), sql),
        })
    }

    fn present(&mut self, value: Option<Value>) -> Result<Term, Error> {
        match value {
            None => Ok(Term::Missing),
            Some(value) => self.value_term(&value),
        }
    }

    /// `session.<path>` compared with a value of type `ty`: a provider claim
    /// converts as [`claim_as`] says (one rule for every policy form and
    /// query); the session's own parts keep their types.
    fn claim_term(
        &mut self,
        session: &Session,
        path: &[String],
        ty: Option<&ValueType>,
    ) -> Result<Term, Error> {
        let value = session.resolve(path);
        let value = match ty {
            Some(ty) if is_claim(path) => value.and_then(|value| claim_as(ty, value)),
            _ => value,
        };
        self.present(value)
    }

    /// A table by this schema's name for it; its stored name joins the
    /// dependencies.
    fn table(&mut self, name: &str) -> Result<&'a Table, Error> {
        let table = self.schema.table(name)?;
        self.tables.insert(table.stored.clone());
        Ok(table)
    }

    // ---- root queries ---------------------------------------------------

    /// `GROUP BY` over the effective, filtered, policy-checked rows. Each
    /// group is a synthetic row whose id is a hash of its group key (column
    /// 0 carries the raw key; the executor hashes it), so subscriptions diff
    /// groups like rows. Output cells: the group column, then aggregates.
    fn compile_aggregate(
        mut self,
        query: &Query,
        aggregate: &crate::query::AggregateQuery,
        table: &Table,
        from: &str,
        alias: &str,
        wheres: &[String],
    ) -> Result<Compiled, Error> {
        use crate::query::AggregateFunction as F;
        let mut projection = Vec::new();
        let mut outputs = Vec::new();
        // The group cell. A chunked one groups only the rows naming that
        // cell (SPEC 19.5).
        // Each output an `ORDER BY` names, as it orders (an enum's rank in
        // the query schema's declaration order).
        let mut ordered: BTreeMap<String, String> = BTreeMap::new();
        // A group's identity is its key's value: an enum variant by name,
        // so a renumbering keeps it.
        let mut group_key = None;
        let group = match &aggregate.group_by {
            Some(column) => {
                let sql = column_sql(table, alias, column)?;
                let column = table.column(column).expect("checked");
                projection.push((column.name.clone(), column.ty.clone(), column.tags.clone()));
                outputs.push(sql.clone());
                if let Some(rank) = column.rank_sql(&sql) {
                    ordered.insert(column.name.clone(), rank);
                }
                group_key = column
                    .tags
                    .as_ref()
                    .map(|tags| tags.borrow().name_sql(&sql));
                Some(sql)
            }
            None => None,
        };
        for output in &aggregate.aggregates {
            let input = |column: &Option<String>| -> Result<(String, ValueType), Error> {
                let column = column
                    .as_deref()
                    .ok_or_else(|| query_error(format!("`{}` needs a column", output.alias)))?;
                let ty = table
                    .column(column)
                    .ok_or_else(|| {
                        query_error(format!("unknown column `{}.{column}`", table.name))
                    })?
                    .ty
                    .clone();
                let ty = match ty {
                    ValueType::Nullable(inner) => *inner,
                    ty => ty,
                };
                Ok((column_sql(table, alias, column)?, ty))
            };
            // MIN and MAX of an enum column are variants, in the query
            // schema's declaration order.
            let enum_column = output
                .column
                .as_deref()
                .and_then(|column| table.column(column))
                .filter(|column| column.tags.is_some())
                .filter(|_| matches!(output.function, F::Min | F::Max));
            let tags = enum_column.and_then(|column| column.tags.clone());
            let (sql, ty) = match output.function {
                F::Count => match &output.column {
                    None => ("COUNT(*)".to_owned(), ValueType::U64),
                    Some(_) => (
                        format!("COUNT({})", input(&output.column)?.0),
                        ValueType::U64,
                    ),
                },
                F::Avg => {
                    // SQLite's AVG divides a sum, which overflows to
                    // infinity for large finite inputs; then the inputs,
                    // scaled exactly by a power of two, average instead.
                    let column = input(&output.column)?.0;
                    (
                        format!(
                            "(CASE WHEN COUNT({column}) = 0 THEN NULL \
                             WHEN abs(AVG({column})) <= {max:e} THEN AVG({column}) \
                             ELSE AVG({column} * {down:e}) * {up:e} END)",
                            max = f64::MAX,
                            down = 2f64.powi(-128),
                            up = 2f64.powi(128),
                        ),
                        ValueType::Nullable(Box::new(ValueType::F64)),
                    )
                }
                F::Sum | F::Min | F::Max => {
                    let (column, ty) = input(&output.column)?;
                    let name = match output.function {
                        F::Sum => "SUM",
                        F::Min => "MIN",
                        _ => "MAX",
                    };
                    let rank = enum_column.and_then(|enum_column| {
                        let rank = enum_column.rank_sql(&column)?;
                        Some((enum_column, format!("{name}({rank})")))
                    });
                    match rank {
                        Some((enum_column, rank)) => {
                            ordered.insert(output.alias.clone(), rank.clone());
                            (
                                enum_column.unrank_sql(&rank),
                                ValueType::Nullable(Box::new(ty)),
                            )
                        }
                        None => (
                            format!("{name}({column})"),
                            ValueType::Nullable(Box::new(ty)),
                        ),
                    }
                }
            };
            outputs.push(format!("{sql} AS {}", quote(&output.alias)));
            projection.push((output.alias.clone(), ty, tags));
        }
        let mut keys = Vec::new();
        for key in &query.order_by {
            let direction = match key.direction {
                OrderDirection::Asc => "ASC",
                OrderDirection::Desc => "DESC",
            };
            let term = if let Some(rank) = ordered.get(&key.column) {
                rank.clone()
            } else if aggregate.group_by.as_deref() == Some(key.column.as_str()) {
                group.clone().expect("grouped")
            } else if aggregate.aggregates.iter().any(|a| a.alias == key.column) {
                quote(&key.column)
            } else {
                return Err(query_error(format!(
                    "aggregate queries order by a group column or an aggregate alias, not `{}`",
                    key.column
                )));
            };
            keys.push(format!("{term} {direction}"));
        }
        let (key, group_by) = match &group {
            Some(sql) => {
                keys.push(format!("{sql} ASC"));
                (
                    group_key.unwrap_or_else(|| sql.clone()),
                    format!(" GROUP BY {sql}"),
                )
            }
            None => ("NULL".to_owned(), String::new()),
        };
        let order = if keys.is_empty() {
            String::new()
        } else {
            format!(" ORDER BY {}", keys.join(", "))
        };
        let limit = self.bind(Sql::Integer(query.limit.map_or(-1, |l| l as i64)));
        let offset = self.bind(Sql::Integer(query.offset as i64));
        let sql = format!(
            "SELECT {key}, 0, 0, {} FROM {from} AS {alias} WHERE {}{group_by}{order} \
             LIMIT {limit} OFFSET {offset}",
            outputs.join(", "),
            and(wheres),
        );
        Ok(Compiled {
            sql,
            partial: Vec::new(),
            params: self.params,
            projection,
            tables: self.tables,
            aggregate: true,
            joined: 0,
            versioned: false,
            union: false,
            writer: false,
        })
    }

    pub(crate) fn compile_query(
        self,
        query: &Query,
        include_deleted: bool,
    ) -> Result<Compiled, Error> {
        self.within_length(
            |ctx| ctx.compile_whole(query, include_deleted),
            |compiled| compiled.sql.len(),
        )
    }

    /// What `compile` makes, unless making past rows once ([`past_once`])
    /// takes the statement past the length managed storage allows: that form
    /// can be the longer one, and a rule that fits without it keeps working.
    fn within_length<T>(
        self,
        compile: impl Fn(Self) -> Result<T, Error>,
        length: impl Fn(&T) -> usize,
    ) -> Result<T, Error> {
        let mut without = self.clone();
        let compiled = compile(self)?;
        if !without.fits_otherwise(length(&compiled)) {
            return Ok(compiled);
        }
        without.past_once = false;
        compile(without)
    }

    /// Whether a statement of `length` this context made is too long for
    /// managed storage, and may fit when compiled again without making past
    /// rows once ([`Ctx::with_past_once`]).
    pub(crate) fn fits_otherwise(&self, length: usize) -> bool {
        let again = self.short_statements && length > STATEMENT_MAX && self.past_once;
        #[cfg(any(test, feature = "testing"))]
        COMPILED_AGAIN.set(COMPILED_AGAIN.get() + usize::from(again));
        again
    }

    /// `on`: rules may make past rows once per statement, the default.
    pub(crate) fn with_past_once(mut self, on: bool) -> Self {
        self.past_once &= on;
        self
    }

    fn compile_whole(mut self, query: &Query, include_deleted: bool) -> Result<Compiled, Error> {
        self.lift_row_keys = !narrowed_to_ids(query);
        let schema = self.schema;
        let mut compiled = self.compile_shape(query, include_deleted)?;
        if !query.partial.is_empty() {
            compiled.partial = partial_projection(schema, &query.table, &query.partial, &compiled)?;
        }
        Ok(compiled)
    }

    fn compile_shape(mut self, query: &Query, include_deleted: bool) -> Result<Compiled, Error> {
        if let Some(column) = deletion_column(query) {
            if !include_deleted {
                return Err(query_error(format!(
                    "Reading {column} requires includeDeleted"
                )));
            }
            // includeDeleted widens only the root: joined rows are live.
            if !query.joins.is_empty() || query.flat_join.is_some() {
                return Err(unsupported(format!("reading {column} in joins")));
            }
        }
        if query.flat_join.is_some() {
            return self.compile_flat_join(query);
        }
        if let Some(source) = crate::schema::history::history_source_table(&query.table) {
            if !query.policy_branches.is_empty()
                || !query.inherits.is_empty()
                || query.relation.is_some()
            {
                return Err(unsupported("joins or relationships in history queries"));
            }
            return self.compile_history(query, source, include_deleted);
        }
        if query.flat_join.is_some() {
            return self.compile_flat_join(query);
        }
        if let Some(plan) = crate::db::union_plan(query, self.schema)? {
            return self.compile_union(plan, include_deleted);
        }
        if !query.policy_branches.is_empty()
            || !query.inherits.is_empty()
            || query.relation.is_some()
        {
            return Err(unsupported(
                "this query form (policy branches, inherits, relation)",
            ));
        }
        self.pinning = self.hoist_pins;
        let (table, projection, mut wheres) = self.root_rows(query, include_deleted)?;
        let alias = "t";
        if let Some(aggregate) = &query.aggregate {
            if !query.array_subqueries.is_empty() || query.select.is_some() {
                return Err(unsupported(
                    "aggregates with selections or array subqueries",
                ));
            }
            let from = self.source(table)?;
            return self.compile_aggregate(query, aggregate, table, &from, alias, &wheres);
        }
        let mut terms = row_order_terms(table, alias, &query.order_by, RowSource::Current)?;
        if let Some(cursor) = &query.after {
            if table.branch_by.is_empty()
                && let Some(id) = terms
                    .iter()
                    .position(|term| matches!(term.key, OrderKey::Column("id")))
            {
                terms.truncate(id + 1);
            }
            let columns: BTreeSet<_> = query.cursor_columns(&table.branch_by).collect();
            terms.retain(|term| match term.key {
                OrderKey::Column(name) => columns.contains(name),
                _ => true,
            });
            if let Some(part) = query
                .partial
                .iter()
                .find(|part| columns.contains(part.column.as_str()))
            {
                return Err(unsupported(format!(
                    "cursor pagination with a partial selection of `{}`",
                    part.column
                )));
            }
            let ranges = self.cursor_ranges(table, &terms, cursor)?;
            if ranges.len() == 1 {
                wheres.extend(ranges);
            } else {
                return self.compile_cursor_ranges(query, table, projection, wheres, terms, ranges);
            }
        }
        let order = order_clause(&terms);
        let columns = projection
            .iter()
            .map(|(name, ..)| Ok(format!(", {}", column_sql(table, alias, name)?)))
            .collect::<Result<String, Error>>()?;
        let limit = self.bind(Sql::Integer(query.limit.map_or(-1, |l| l as i64)));
        let offset = self.bind(Sql::Integer(query.offset as i64));
        let merged = if wheres.iter().map(String::len).sum::<usize>() <= MERGED_CUT_CONDITIONS_MAX {
            self.merged_cut_read(query, table)
        } else {
            None
        };
        let sql = match merged {
            Some(CutArms { visible, history }) => {
                // A window read through a cut: its rows are the current
                // rows visible at the cut and the history images of rows
                // changed since. Ordering and windowing their `UNION ALL`
                // as a whole reads, checks and sorts every matching row
                // before the window cuts it (SQLite carries no index order
                // through a union). Instead each arm applies the
                // conditions itself and orders its own rows, the current
                // one straight off an index that matches the order, and
                // SQLite merges the two ordered arms (`MERGE (UNION ALL)`),
                // stopping once the window is full: only the rows up to
                // the window's end are read and policy-checked. The order
                // keys ride along after the writer, which the executor
                // does not read, so the merge can name them.
                let keys: String = terms.iter().map(|term| format!(", {}", term.sql)).collect();
                // 1-based: id, _clock, _state, the projection, _writer.
                let first = 5 + projection.len();
                let merge: Vec<String> = terms
                    .iter()
                    .enumerate()
                    .map(|(i, term)| format!("{} {}", first + i, term.sql_direction()))
                    .collect();
                let name = quote(&table.stored);
                let wheres = and(&wheres);
                format!(
                    "SELECT {alias}.id, {alias}._clock, {alias}._state{columns}, {alias}._writer{keys} \
                     FROM {name} AS {alias} WHERE ({visible}) AND {wheres} \
                     UNION ALL SELECT {alias}.id, {alias}._clock, {alias}._state{columns}, {alias}._writer{keys} \
                     FROM ({history}) AS {alias} WHERE {wheres} \
                     ORDER BY {} LIMIT {limit} OFFSET {offset}",
                    merge.join(", "),
                )
            }
            None => {
                let source = self.source(table)?;
                format!(
                    "SELECT {alias}.id, {alias}._clock, {alias}._state{columns}, {alias}._writer FROM {source} \
                     AS {alias} WHERE {} ORDER BY {order} LIMIT {limit} OFFSET {offset}",
                    and(&wheres),
                )
            }
        };
        Ok(Compiled {
            sql,
            params: self.params,
            projection,
            tables: self.tables,
            aggregate: false,
            joined: 0,
            versioned: false,
            union: false,
            writer: true,
            partial: Vec::new(),
        })
    }

    /// A plain query's root table (read as `t`), its projection, and the
    /// conditions its rows meet: filters, traversals, required includes and
    /// array requirements, the read policy, and liveness.
    fn root_rows(
        &mut self,
        query: &Query,
        include_deleted: bool,
    ) -> Result<(&'a Table, Vec<Projected>, Vec<String>), Error> {
        let table = self.table(&query.table)?;
        let projection = projection(table, query.select.as_deref())?;
        let alias = "t";
        let mut wheres = Vec::new();
        // An erased row (SPEC 4 §4.11) is in no read: its tombstone has no
        // content to list, not even among deleted rows.
        let left_out = if include_deleted {
            STATE_PURGED
        } else {
            STATE_DELETED
        };
        wheres.push(format!("({alias}._state & {left_out}) = 0"));
        for filter in &query.filters {
            self.capture_pins = matches!(filter, Predicate::Eq(..));
            let sql = self.predicate(filter, table, alias);
            self.capture_pins = false;
            wheres.push(sql?);
        }
        for reachable in &query.reachable {
            wheres.push(self.reachable(reachable, table, alias)?);
        }
        for join in &query.joins {
            wheres.push(self.join_exists(join, table, alias)?);
        }
        for include in &query.includes {
            let column = include.path.split('.').next().unwrap_or_default();
            let target_name = table
                .references
                .get(column)
                .ok_or_else(|| query_error(format!("`{}` is not a reference", include.path)))?;
            let target = self.table(target_name)?;
            if include.path.contains('.') {
                return Err(unsupported("multi-hop include paths"));
            }
            if include.require {
                // Resolvable means readable: a target the reader may not
                // read is as missing as a deleted one.
                let i = self.alias("i");
                let readable = match self.policy {
                    Some(session) => format!(" AND {}", self.read_policy(target, &i, session)?),
                    None => String::new(),
                };
                wheres.push(format!(
                    "EXISTS (SELECT 1 FROM {} AS {i} WHERE {i}.id = {alias}.{} AND ({i}._state & {STATE_DELETED}) = 0{readable})",
                    self.source(target)?,
                    quote(table.stored_name(column))
                ));
            }
        }
        for array in &query.array_subqueries {
            self.validate_array(array)?;
        }
        self.array_requirements(table, alias, &query.array_subqueries, &mut wheres)?;
        if let Some(session) = self.policy {
            // The root's policy is ANDed with these filters in one WHERE:
            // a row it is checked for has each pinned column equal (`IS`)
            // to its literal, so the policy may read the literal instead,
            // and a term that read only pinned columns of the row runs
            // once per statement, not once per row. Only a plain read's
            // root pins (`compile_shape` sets `pinning`).
            let pinning = std::mem::take(&mut self.pinning);
            self.pinning = pinning && !self.pins.is_empty();
            let policy = self.read_policy(table, alias, session);
            self.pinning = false;
            wheres.push(policy?);
        }
        self.pins.clear();
        Ok((table, projection, wheres))
    }

    /// A union: each arm's rows under its own conditions and read policy,
    /// labelled with the arm (column 3), `UNION ALL`, then ordered and
    /// windowed as a whole. Ties break by row id, then by arm label, in
    /// the last key's direction, so a row matched by several arms has a
    /// stable place for each.
    fn compile_union(
        mut self,
        plan: crate::db::UnionPlan,
        include_deleted: bool,
    ) -> Result<Compiled, Error> {
        let alias = "t";
        let mut projection = Vec::new();
        let mut arms = Vec::with_capacity(plan.arms.len());
        let mut keys = Vec::new();
        for (label, arm) in &plan.arms {
            let unsupported_arm = [
                (arm.flat_join.is_some(), "flat joins"),
                (
                    crate::schema::history::history_source_table(&arm.table).is_some(),
                    "history reads",
                ),
                (!arm.policy_branches.is_empty(), "policy branches"),
                (!arm.inherits.is_empty(), "inherited-policy traversals"),
                (arm.aggregate.is_some(), "aggregates"),
                (!arm.includes.is_empty(), "includes"),
                (!arm.array_subqueries.is_empty(), "array subqueries"),
                (arm.select.is_some(), "select projections"),
            ];
            if let Some((_, feature)) = unsupported_arm.iter().find(|(present, _)| *present) {
                return Err(unsupported(format!("union arms with {feature}")));
            }
            if let Some(column) = deletion_column(arm) {
                if !include_deleted {
                    return Err(query_error(format!(
                        "Reading {column} requires includeDeleted"
                    )));
                }
                if !arm.joins.is_empty() {
                    return Err(unsupported(format!("reading {column} in joins")));
                }
            }
            let (table, arm_projection, wheres) = self.root_rows(arm, include_deleted)?;
            let columns = arm_projection
                .iter()
                .enumerate()
                .map(|(i, (name, ..))| Ok(format!(", {} AS c{i}", column_sql(table, alias, name)?)))
                .collect::<Result<String, Error>>()?;
            let label = self.bind(Sql::Text(label.as_bytes().to_vec()));
            keys = sql_order_terms(table, alias, explicit_order(&plan.order_by))?;
            let keys_sql: String = keys
                .iter()
                .enumerate()
                .map(|(i, key)| format!(", {} AS k{i}", key.sql))
                .collect();
            let source = self.source(table)?;
            let mut body = format!(
                "SELECT {alias}.id AS id, {alias}._clock AS _clock, {alias}._state AS _state, \
                 {label} AS _arm{columns}{keys_sql}, {alias}._writer AS _writer FROM {source} AS {alias} \
                 WHERE {}",
                and(&wheres)
            );
            // An arm's own window applies before the union.
            if arm.limit.is_some() || arm.offset != 0 {
                let order = order_clause(&row_order_terms(
                    table,
                    alias,
                    &arm.order_by,
                    RowSource::Current,
                )?);
                let limit = self.bind(Sql::Integer(arm.limit.map_or(-1, |l| l as i64)));
                let offset = self.bind(Sql::Integer(arm.offset as i64));
                body = format!(
                    "SELECT * FROM ({body} ORDER BY {order} LIMIT {limit} OFFSET {offset})"
                );
            }
            projection = arm_projection;
            arms.push(body);
        }
        let tie = match plan.order_by.last().map(|key| key.direction) {
            Some(OrderDirection::Desc) => "DESC",
            _ => "ASC",
        };
        let mut order: Vec<String> = keys
            .iter()
            .enumerate()
            .map(|(i, key)| format!("k{i} {}", key.sql_direction()))
            .collect();
        order.push(format!("id {tie}"));
        order.push(format!("_arm {tie}"));
        let limit = self.bind(Sql::Integer(plan.limit.map_or(-1, |l| l as i64)));
        let offset = self.bind(Sql::Integer(plan.offset as i64));
        let columns: String = (0..projection.len()).map(|i| format!(", c{i}")).collect();
        let sql = format!(
            "SELECT id, _clock, _state, _arm{columns}, _writer FROM ({}) ORDER BY {} \
             LIMIT {limit} OFFSET {offset}",
            arms.join(" UNION ALL "),
            order.join(", ")
        );
        Ok(Compiled {
            sql,
            params: self.params,
            projection,
            tables: self.tables,
            aggregate: false,
            joined: 0,
            versioned: false,
            union: true,
            writer: true,
            partial: Vec::new(),
        })
    }

    /// A flat join: one row per matching tuple of the root and each joined
    /// source, every source live and read-policy filtered. Cells are each
    /// source's columns qualified as `<source>.<column>`, root first; a
    /// row's id is its root's, and its joined source ids follow it, so the
    /// tuple is its occurrence. Filters name qualified columns, or
    /// unqualified ones only one source has, and each conjunct reads one
    /// source. Ordered by the occurrence.
    ///
    /// A `history.<table>` source lists its rows' versions (gated by the
    /// current row, as a history read is), so each version is its own
    /// occurrence. It must be bounded by row id: an id filter, or a join
    /// key on its `id` whose other side reads a bounded source.
    fn compile_flat_join(mut self, query: &Query) -> Result<Compiled, Error> {
        let Some(flat_join) = &query.flat_join else {
            unreachable!("compile_flat_join on a query without one")
        };
        let combined = [
            (flat_join.sources.is_empty(), "zero joined sources"),
            (!query.joins.is_empty(), "existential joins"),
            (!query.policy_branches.is_empty(), "policy branches"),
            (!query.reachable.is_empty(), "reachability"),
            (!query.inherits.is_empty(), "inherited-policy traversals"),
            (!query.includes.is_empty(), "includes"),
            (!query.array_subqueries.is_empty(), "array subqueries"),
            (query.relation.is_some(), "relations"),
            (query.select.is_some(), "select projections"),
            (!query.order_by.is_empty(), "ordering"),
            (query.aggregate.is_some(), "aggregates"),
            (query.limit.is_some(), "limits"),
            (query.offset != 0, "offsets"),
        ];
        if let Some((_, feature)) = combined.iter().find(|(present, _)| *present) {
            return Err(unsupported(format!("flat joins with {feature}")));
        }
        let mut declared = vec![(
            flat_join
                .root_alias
                .clone()
                .unwrap_or_else(|| query.table.clone()),
            query.table.clone(),
            "t".to_owned(),
        )];
        for source in &flat_join.sources {
            let name = source.alias.clone().unwrap_or_else(|| source.table.clone());
            if declared.iter().any(|(seen, ..)| *seen == name) {
                return Err(query_error(format!("flat join duplicate source `{name}`")));
            }
            let alias = self.alias("f");
            declared.push((name, source.table.clone(), alias));
        }
        // Each source as it reads: a history source as its versions (whose
        // SQL waits for its bound), others as their table.
        let mut sources: Vec<FlatSource<'a>> = Vec::with_capacity(declared.len());
        for (name, table, alias) in declared {
            let history = crate::schema::history::history_source_table(&table);
            let base = self.table(history.unwrap_or(&table))?;
            let (table, sql) = match history {
                Some(_) => (history::versions_table(base), None),
                None => (base.clone(), Some(self.source(base)?)),
            };
            sources.push(FlatSource {
                name,
                base,
                table,
                alias,
                history: history.is_some(),
                sql,
            });
        }
        let resolve = |sources: &[FlatSource], column: &str| -> Result<(usize, String), Error> {
            let (scope, field) = match column.find(".$") {
                Some(at) => (&column[..at], &column[at + 1..]),
                None => column.rsplit_once('.').unwrap_or(("", column)),
            };
            let has = |table: &Table, field: &str| {
                field == "id" || field == "_id" || column_sql(table, "t", field).is_ok()
            };
            let public = |field: &str| if field == "_id" { "id" } else { field }.to_owned();
            if let Some(at) = sources.iter().position(|source| source.name == scope) {
                if !has(&sources[at].table, field) {
                    return Err(query_error(format!("unknown flat join column `{column}`")));
                }
                return Ok((at, public(field)));
            }
            let mut found = (0..sources.len()).filter(|&at| has(&sources[at].table, column));
            match (found.next(), found.next()) {
                (Some(at), None) => Ok((at, public(column))),
                (Some(_), Some(_)) => Err(query_error(format!(
                    "ambiguous flat join column `{column}`; qualify its source"
                ))),
                (None, _) => Err(query_error(format!("unknown flat join column `{column}`"))),
            }
        };
        let mut keys = Vec::with_capacity(flat_join.sources.len());
        for (at, source) in flat_join.sources.iter().enumerate() {
            let left = resolve(&sources[..=at], &source.on.left)?;
            let right = resolve(&sources, &source.on.right)?;
            if right.0 != at + 1 {
                return Err(query_error(format!(
                    "flat join condition `{}` must name the joined source `{}`",
                    source.on.right,
                    sources[at + 1].name
                )));
            }
            keys.push((left, right));
        }
        // Filters, each conjunct routed to the one source it reads.
        let mut routed: Vec<(usize, Predicate)> = Vec::new();
        for filter in &query.filters {
            let mut conjuncts = Vec::new();
            flatten_all(filter, &mut conjuncts);
            for conjunct in conjuncts {
                let mut predicate = conjunct.clone();
                let mut reads = BTreeSet::new();
                let mut failed = None;
                predicate.for_each_operand_mut(&mut |operand| {
                    if let Operand::Column(column) = operand {
                        match resolve(&sources, column) {
                            Ok((at, field)) => {
                                reads.insert(at);
                                *column = field;
                            }
                            Err(error) => failed = failed.take().or(Some(error)),
                        }
                    }
                });
                if let Some(error) = failed {
                    return Err(error);
                }
                if reads.len() > 1 {
                    return Err(unsupported("flat join filters spanning multiple sources"));
                }
                routed.push((reads.first().copied().unwrap_or(0), predicate));
            }
        }
        // Bound history sources until none is left: by an id filter, else
        // by a key on their id whose other side is bound.
        while let Some(at) = sources.iter().position(|source| source.sql.is_none()) {
            let mut bound = routed
                .iter()
                .filter(|(source, _)| *source == at)
                .find_map(|(_, predicate)| history::bounding_id(predicate))
                .map(history::HistoryBound::Filter);
            if bound.is_none() {
                for ((left, left_column), (right, right_column)) in &keys {
                    let other = match (*left == at, *right == at) {
                        (true, false) if left_column == "id" => (*right, right_column),
                        (false, true) if right_column == "id" => (*left, left_column),
                        _ => continue,
                    };
                    let source = &sources[other.0];
                    let Some(sql) = &source.sql else { continue };
                    let b = self.alias("b");
                    bound = Some(history::HistoryBound::Ids(format!(
                        "SELECT {} FROM {sql} AS {b} WHERE ({b}._state & {STATE_DELETED}) = 0",
                        column_sql(&source.table, &b, other.1)?
                    )));
                    break;
                }
            }
            let Some(bound) = bound else {
                return Err(query_error(
                    "unsupported relation query: Reading history without a bounded row access \
                     path is not supported in history queries yet",
                ));
            };
            let base = sources[at].base;
            let (sql, _) = self.history_source(&base.name, bound, false)?;
            sources[at].sql = Some(sql);
        }
        let sql_of = |source: &FlatSource| source.sql.clone().expect("every source is bound");
        let mut joins = String::new();
        for ((left, left_column), (right, right_column)) in &keys {
            let (left, right) = (&sources[*left], &sources[*right]);
            if (left.history || right.history)
                && (is_array(&left.table, left_column) || is_array(&right.table, right_column))
            {
                return Err(unsupported("flat joins of history on array columns"));
            }
            let on = self.join_key(
                (&left.table, &left.alias, left_column),
                (&right.table, &right.alias, right_column),
            )?;
            joins.push_str(&format!(
                " JOIN {} AS {alias} ON ({alias}._state & {STATE_DELETED}) = 0 AND {on}",
                sql_of(right),
                alias = right.alias
            ));
        }
        let mut wheres = vec![format!("(t._state & {STATE_DELETED}) = 0")];
        for (at, predicate) in &routed {
            let source = &sources[*at];
            wheres.push(self.predicate(predicate, &source.table, &source.alias)?);
        }
        if let Some(session) = self.policy {
            // History sources are gated by their current rows already.
            for source in sources.iter().filter(|source| !source.history) {
                wheres.push(self.read_policy(&source.table, &source.alias, session)?);
            }
        }
        let version = |source: &FlatSource| match source.history {
            true => format!(
                "{}.{}",
                source.alias,
                quote(crate::schema::history::TRANSACTION_ID_COLUMN)
            ),
            false => "NULL".to_owned(),
        };
        let mut ids = format!(", {}", version(&sources[0]));
        let mut order = vec!["t.id".to_owned()];
        if sources[0].history {
            order.push("t._clock".to_owned());
        }
        let mut projection = Vec::new();
        let mut columns = String::new();
        for (at, source) in sources.iter().enumerate() {
            if at > 0 {
                ids.push_str(&format!(", {}.id, {}", source.alias, version(source)));
                order.push(format!("{}.id", source.alias));
                if source.history {
                    order.push(format!("{}._clock", source.alias));
                }
            }
            for (column, ty, tags) in crate::compile::projection(&source.table, None)? {
                columns.push_str(&format!(
                    ", {}",
                    column_sql(&source.table, &source.alias, &column)?
                ));
                projection.push((format!("{}.{column}", source.name), ty, tags));
            }
        }
        // The root's writer. A history root lists only accepted versions,
        // which have none; NO_WRITER there is a fail-safe for a pending one.
        let writer = if sources[0].history {
            let (node, tx) = crate::db::sync::NO_WRITER;
            let none = crate::db::sync::writer_bytes(node, tx);
            self.bind(Sql::Blob(none))
        } else {
            "t._writer".to_owned()
        };
        let sql = format!(
            "SELECT t.id, t._clock, t._state{ids}{columns}, {writer} FROM {} AS t{joins} \
             WHERE {} ORDER BY {}",
            sql_of(&sources[0]),
            and(&wheres),
            order.join(", ")
        );
        Self::drop_unnamed(&sql, &mut self.params);
        Ok(Compiled {
            sql,
            partial: Vec::new(),
            params: self.params,
            projection,
            tables: self.tables,
            aggregate: false,
            joined: sources.len() - 1,
            versioned: true,
            union: false,
            writer: true,
        })
    }

    /// A flat join's key equality, `left = right`; when one side is an
    /// array, any of its elements equal to the other side.
    fn join_key(
        &mut self,
        left: (&Table, &str, &str),
        right: (&Table, &str, &str),
    ) -> Result<String, Error> {
        let element = |table: &Table, column: &str| {
            let ty = table.column(column).map(|column| match &column.ty {
                ValueType::Nullable(inner) => inner.as_ref().clone(),
                ty => ty.clone(),
            });
            match ty {
                Some(ValueType::Array(element)) => Some(*element),
                _ => None,
            }
        };
        let side = |(table, alias, column): (&Table, &str, &str)| column_sql(table, alias, column);
        let (array, scalar) = match (element(left.0, left.2), element(right.0, right.2)) {
            (None, None) => return Ok(format!("{} = {}", side(left)?, side(right)?)),
            (Some(element), None) => ((left, element), right),
            (None, Some(element)) => ((right, element), left),
            (Some(_), Some(_)) => return Err(unsupported("flat joins on two array columns")),
        };
        let ((array, element), scalar) = (array, scalar);
        let r = self.alias("r");
        let member = match element {
            ValueType::Uuid => array_element_id(&r),
            _ => format!("{r}.value"),
        };
        Ok(format!(
            "EXISTS (SELECT 1 FROM json_each({}) AS {r} WHERE {member} = {})",
            side(array)?,
            side(scalar)?
        ))
    }

    /// The conditions a row of `table` (as `alias`) meets for its required
    /// array relations: a parent whose required relation is missing rows is
    /// left out, at the root or nested.
    fn array_requirements(
        &mut self,
        table: &'a Table,
        alias: &str,
        arrays: &[ArraySubquery],
        wheres: &mut Vec<String>,
    ) -> Result<(), Error> {
        for array in arrays {
            if array.requirement == ArraySubqueryRequirement::Optional {
                continue;
            }
            let child = self.table(&array.table)?;
            let c = self.alias("c");
            let outer = column_sql(table, alias, &array.outer_column)?;
            let mut conds = vec![format!("({c}._state & {STATE_DELETED}) = 0")];
            for filter in &array.filters {
                conds.push(self.predicate(filter, child, &c)?);
            }
            // A child counts only if the relation would return it: one the
            // reader may read, meeting its own nested requirements
            // (`compile_children` applies both).
            self.array_requirements(child, &c, &array.nested_arrays, &mut conds)?;
            if let Some(session) = self.policy {
                conds.push(self.read_policy(child, &c, session)?);
            }
            let source = self.source(child)?;
            if is_array(table, &array.outer_column) {
                // A forward array relation: one child per element, in the
                // array's order and with its duplicates.
                let r = self.alias("r");
                conds.push(format!(
                    "{} = {}",
                    column_sql(child, &c, &array.inner_column)?,
                    array_element_id(&r)
                ));
                let matched = format!(
                    "SELECT 1 FROM json_each({outer}) AS {r} JOIN {source} AS {c} ON {}",
                    conds.join(" AND ")
                );
                wheres.push(match array.requirement {
                    ArraySubqueryRequirement::AtLeastOne => format!("EXISTS ({matched})"),
                    _ => {
                        format!("((SELECT count(*) FROM ({matched})) = json_array_length({outer}))")
                    }
                });
                continue;
            }
            if array.requirement == ArraySubqueryRequirement::MatchCorrelationCardinality {
                return Err(unsupported(
                    "cardinality-matching requirements on scalar relations",
                ));
            }
            conds.push(correlate(child, &c, &array.inner_column, &outer)?);
            wheres.push(format!(
                "EXISTS (SELECT 1 FROM {source} AS {c} WHERE {})",
                conds.join(" AND ")
            ));
        }
        Ok(())
    }

    fn validate_array(&mut self, array: &ArraySubquery) -> Result<(), Error> {
        let child = self.table(&array.table)?;
        column_sql(child, "c", &array.inner_column)?;
        projection(child, array.select.as_deref())?;
        for nested in &array.nested_arrays {
            self.validate_array(nested)?;
        }
        Ok(())
    }

    /// Checks `query`'s array relations as reads of them would compile them
    /// ([`Ctx::compile_children`]): parent and child columns, filters and
    /// order, nested relations too. An optional relation is compiled only
    /// per parent row, so without this a bad filter or order would pass
    /// `prepare` and fail at read time. For `prepare` only: reads don't run
    /// it.
    ///
    /// Also checks what each column's type supports beyond what compiling
    /// it does ([`check_operators`]) everywhere a query names columns: its
    /// filters and order, its joins (hop seeds) and their nested joins, every
    /// union arm and the union's order, history reads (against their source
    /// table), and every relation.
    pub(crate) fn validate_prepared(mut self, query: &Query) -> Result<(), Error> {
        self.validate_rules(query)
    }

    fn validate_rules(&mut self, query: &Query) -> Result<(), Error> {
        let name =
            crate::schema::history::history_source_table(&query.table).unwrap_or(&query.table);
        // A source compiling resolved but that isn't a table of the schema
        // (none today besides history) has no column types to check.
        let Ok(table) = self.table(name) else {
            return Ok(());
        };
        match &query.flat_join {
            None => {
                let source_order = query.order_by.iter().filter(|order| {
                    !query.aggregate.as_ref().is_some_and(|aggregate| {
                        aggregate.aggregates.iter().any(|a| a.alias == order.column)
                    })
                });
                check_operators_by(&|column| table.column(column), &query.filters, source_order)?;
            }
            Some(flat) => {
                let mut sources: Vec<(&str, &'a Table)> = vec![(
                    flat.root_alias.as_deref().unwrap_or(query.table.as_str()),
                    table,
                )];
                for source in &flat.sources {
                    let name = crate::schema::history::history_source_table(&source.table)
                        .unwrap_or(&source.table);
                    let joined = self.table(name)?;
                    sources.push((
                        source.alias.as_deref().unwrap_or(source.table.as_str()),
                        joined,
                    ));
                }
                // `alias.column`, or a bare name the root or else exactly
                // one joined table has.
                // The alias may hold dots (`history.posts`); the column
                // follows the last one.
                let lookup = |name: &str| match name.rsplit_once('.') {
                    Some((alias, column)) => sources
                        .iter()
                        .find(|(name, _)| *name == alias)
                        .and_then(|(_, table)| table.column(column)),
                    None => table.column(name).or_else(|| {
                        let mut found = sources[1..].iter().filter_map(|(_, t)| t.column(name));
                        let first = found.next();
                        if found.next().is_some() { None } else { first }
                    }),
                };
                check_operators_by(&lookup, &query.filters, &query.order_by)?;
            }
        }
        self.check_joins(&query.joins)?;
        for reachable in &query.reachable {
            let access = self.table(&reachable.access_table)?;
            check_operators(access, &reachable.access_filters, &[])?;
            let edge = self.table(&reachable.edge_table)?;
            check_operators(edge, &reachable.edge_filters, &[])?;
            if let Some(seed) = &reachable.seed {
                let seeds = self.table(&seed.table)?;
                check_operators(seeds, &seed.filters, &[])?;
            }
        }
        if let Some(plan) = crate::db::union_plan(query, self.schema)? {
            for (_, arm) in &plan.arms {
                self.validate_rules(arm)?;
            }
            check_operators(table, &[], &plan.order_by)?;
        }
        for array in &query.array_subqueries {
            self.check_array(table, array)?;
        }
        Ok(())
    }

    fn check_joins(&mut self, joins: &[crate::query::JoinVia]) -> Result<(), Error> {
        for join in joins {
            let table = self.table(&join.table)?;
            check_operators(table, &join.filters, &[])?;
            self.check_joins(&join.nested_joins)?;
        }
        Ok(())
    }

    fn check_array(&mut self, parent: &'a Table, array: &ArraySubquery) -> Result<(), Error> {
        let child = self.table(&array.table)?;
        column_sql(child, "c", &array.inner_column)?;
        column_sql(parent, "p", &array.outer_column)?;
        projection(child, array.select.as_deref())?;
        for filter in &array.filters {
            self.predicate(filter, child, "c")?;
        }
        sql_order_terms(child, "c", explicit_order(&array.order_by))?;
        check_operators(child, &array.filters, &array.order_by)?;
        for nested in &array.nested_arrays {
            self.check_array(child, nested)?;
        }
        Ok(())
    }

    /// One array relation for one parent row.
    /// The rows `array` relates to `parent`, with the index of the bound
    /// parameter that carries `parent` (`None` when it is not bound: NaN
    /// reads as SQL `NULL`). Only that parameter depends on `parent`, so
    /// another parent of the same shape (scalar, or an array of references)
    /// reuses the SQL with it rebound.
    pub(crate) fn compile_children(
        self,
        array: &ArraySubquery,
        parent: &Value,
    ) -> Result<(Compiled, Option<usize>), Error> {
        self.children(array, is_ref_array(parent), Parents::One(parent))
    }

    /// One array relation for many parents at once: the rows `array`
    /// relates to each value of `parents`, a JSON array bound as one
    /// parameter (see [`json_list`]; `blobs` when its items are hex
    /// blobs). Each row carries, after its writer, the index in `parents`
    /// of the parent it belongs to. Rows come grouped by parent in that
    /// order, and each parent's rows are exactly, and in the same order,
    /// what [`Ctx::compile_children`] reads for it: the same filters,
    /// policy, order (ties broken by id) and, per parent, offset and limit.
    /// `elements`: every parent is an array of references. Returns the
    /// index of the parameter holding `parents`, the only one that depends
    /// on them.
    ///
    /// `None` when the batched statement would return more columns than
    /// [`BATCH_COLUMNS_MAX`] where the per-parent one fits: it adds the
    /// parent's index, and a page of an array of references its row
    /// number. `None` too for a page of a reverse relation read through a
    /// branch view or a cut: the per-parent statement reaches each
    /// parent's page through the view, where the batched one would read
    /// the view whole for every parent.
    pub(crate) fn compile_children_batch(
        self,
        array: &ArraySubquery,
        elements: bool,
        parents: Sql,
        blobs: bool,
    ) -> Result<Option<(Compiled, usize)>, Error> {
        let child = self.schema.table(&array.table)?;
        let paged = array.limit.is_some() || array.offset > 0;
        if paged && !elements && !self.reads_table_directly(child) {
            return Ok(None);
        }
        // id, _clock, _state, the projection, _writer, the parent's index
        // and, for a page of an array of references, the row number.
        let width =
            projection(child, array.select.as_deref())?.len() + 5 + usize::from(paged && elements);
        if width > BATCH_COLUMNS_MAX {
            return Ok(None);
        }
        let (compiled, at) = self.children(array, elements, Parents::Batch { parents, blobs })?;
        Ok(Some((compiled, at.expect("a batch binds its parents"))))
    }

    fn children(
        self,
        array: &ArraySubquery,
        elements: bool,
        parents: Parents<'_>,
    ) -> Result<(Compiled, Option<usize>), Error> {
        self.within_length(
            |ctx| ctx.children_of(array, elements, parents.clone()),
            |(compiled, _)| compiled.sql.len(),
        )
    }

    fn children_of(
        mut self,
        array: &ArraySubquery,
        elements: bool,
        parents: Parents<'_>,
    ) -> Result<(Compiled, Option<usize>), Error> {
        let child = self.table(&array.table)?;
        let projection = projection(child, array.select.as_deref())?;
        let alias = "t";
        let parent_param = self.params.len();
        // `parent`: the SQL a child row is correlated with. A batch reads
        // its parents from `json_each` (`_p`), one row per parent, keyed by
        // its index.
        let (parent, parent_param, batch) = match parents {
            Parents::One(value) => match self.value_term(value)? {
                Term::Bound(sql, _) => (sql, Some(parent_param), None),
                _ => ("NULL".to_owned(), None, None),
            },
            Parents::Batch { parents, blobs } => {
                let mark = self.bind(parents);
                let value = if blobs && !elements {
                    "unhex(_p.value)"
                } else {
                    "_p.value"
                };
                (value.to_owned(), Some(parent_param), Some(mark))
            }
        };
        // A forward array relation reads one child per array element, in
        // the array's order and with its duplicates.
        let correlated = if elements {
            array_element_id("r")
        } else {
            parent.clone()
        };
        let mut wheres = vec![
            format!("({alias}._state & {STATE_DELETED}) = 0"),
            correlate(child, alias, &array.inner_column, &correlated)?,
        ];
        for filter in &array.filters {
            wheres.push(self.predicate(filter, child, alias)?);
        }
        self.array_requirements(child, alias, &array.nested_arrays, &mut wheres)?;
        if let Some(session) = self.policy {
            wheres.push(self.read_policy(child, alias, session)?);
        }
        let order = order_clause(&row_order_terms(
            child,
            alias,
            &array.order_by,
            RowSource::Current,
        )?);
        let columns = projection
            .iter()
            .map(|(name, ..)| column_sql(child, alias, name))
            .collect::<Result<Vec<String>, Error>>()?;
        let order = if elements && array.order_by.is_empty() {
            "r.key".to_owned()
        } else {
            order
        };
        let sql = match batch {
            None => {
                let limit = self.bind(Sql::Integer(array.limit.map_or(-1, |l| l as i64)));
                let offset = self.bind(Sql::Integer(array.offset as i64));
                let source = self.source(child)?;
                let source = if elements {
                    format!("json_each({parent}) AS r JOIN {source}")
                } else {
                    source
                };
                let columns: String = columns.iter().map(|c| format!(", {c}")).collect();
                format!(
                    "SELECT {alias}.id, {alias}._clock, {alias}._state{columns}, {alias}._writer FROM {source} \
                     AS {alias} WHERE {} ORDER BY {order} LIMIT {limit} OFFSET {offset}",
                    and(&wheres),
                )
            }
            Some(mark) => {
                let paged = array.limit.is_some() || array.offset > 0;
                let source = self.source(child)?;
                let source = if elements {
                    format!("json_each({mark}) AS _p JOIN json_each(_p.value) AS r JOIN {source}")
                } else {
                    format!("json_each({mark}) AS _p JOIN {source}")
                };
                let mut cells = vec![
                    format!("{alias}.id"),
                    format!("{alias}._clock"),
                    format!("{alias}._state"),
                ];
                cells.extend(columns);
                cells.push(format!("{alias}._writer"));
                cells.push("_p.key".to_owned());
                if paged && !elements {
                    // Each parent's own page, read as its own statement
                    // reads it: ordered and cut by a correlated subquery,
                    // so SQLite walks the relation's index from each
                    // parent and stops at the page's end. Numbering every
                    // child in a window instead reads all of each parent's
                    // children (a room's whole history for its newest
                    // message). The source is the stored table (see
                    // `compile_children_batch`), one row per (id, branch),
                    // so the outer read seeks the page back by those.
                    let limit = self.bind(Sql::Integer(array.limit.map_or(-1, |l| l as i64)));
                    let offset = self.bind(Sql::Integer(array.offset as i64));
                    let page_source = self.source(child)?;
                    format!(
                        "SELECT {} FROM {source} AS {alias} WHERE ({alias}.id, {alias}._branch) IN \
                         (SELECT {alias}.id, {alias}._branch FROM {page_source} AS {alias} WHERE {} ORDER BY {order} LIMIT {limit} OFFSET {offset}) \
                         ORDER BY _p.key, {order}",
                        cells.join(", "),
                        and(&wheres),
                    )
                } else if paged {
                    // A forward array relation's page: its elements
                    // numbered in the relation's order (the array bounds
                    // them), with duplicates, the page kept.
                    let mut keep = Vec::new();
                    if array.offset > 0 {
                        keep.push(format!(
                            "_n > {}",
                            self.bind(Sql::Integer(array.offset as i64))
                        ));
                    }
                    if let Some(limit) = array.limit {
                        let last = (array.offset as i64).saturating_add(limit as i64);
                        keep.push(format!("_n <= {}", self.bind(Sql::Integer(last))));
                    }
                    let named = cells
                        .iter()
                        .enumerate()
                        .map(|(i, cell)| format!("{cell} AS _c{i}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let outer = (0..cells.len())
                        .map(|i| format!("_c{i}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let key = format!("_c{}", cells.len() - 1);
                    format!(
                        "SELECT {outer} FROM (SELECT {named}, ROW_NUMBER() OVER (PARTITION BY _p.key \
                         ORDER BY {order}) AS _n FROM {source} AS {alias} WHERE {}) WHERE {} \
                         ORDER BY {key}, _n",
                        and(&wheres),
                        keep.join(" AND "),
                    )
                } else {
                    format!(
                        "SELECT {} FROM {source} AS {alias} WHERE {} ORDER BY _p.key, {order}",
                        cells.join(", "),
                        and(&wheres),
                    )
                }
            }
        };
        Self::drop_unnamed(&sql, &mut self.params);
        let schema = self.schema;
        let mut compiled = Compiled {
            sql,
            params: self.params,
            projection,
            tables: self.tables,
            aggregate: false,
            joined: 0,
            versioned: false,
            union: false,
            writer: true,
            partial: Vec::new(),
        };
        if !array.partial.is_empty() {
            compiled.partial = partial_projection(schema, &array.table, &array.partial, &compiled)?;
        }
        Ok((compiled, parent_param))
    }

    /// The cell `column` of each row of `table` whose id is in `ids` (a
    /// JSON array of hex ids, [`json_ids`]), read as [`Ctx::compile_cell`]
    /// reads one: through the same view and cut, with no policy or
    /// deletion filter. Each row is (id, cell). Returns the index of the
    /// parameter holding `ids`, the only one that depends on them.
    pub(crate) fn compile_cells(
        mut self,
        table: &str,
        column: &str,
        ids: Sql,
    ) -> Result<(CellRead, usize), Error> {
        let table = self.table(table)?;
        let column = table
            .column(column)
            .ok_or_else(|| unsupported("unknown correlation column"))?;
        let at = self.params.len();
        let ids = self.bind(ids);
        let source = self.source(table)?;
        let sql = format!(
            "SELECT t.id, {} FROM {source} AS t WHERE t.id IN (SELECT unhex(value) FROM json_each({ids}))",
            column.read_sql(format!("t.{}", quote(&column.stored)))
        );
        Ok((
            CellRead {
                sql,
                params: self.params,
                ty: column.ty.clone(),
                tags: column.tags.clone(),
            },
            at,
        ))
    }

    /// One cell of row `id` of `table`, read through the same view and cut
    /// as the rows it came from: a relation's parent value.
    pub(crate) fn compile_cell(
        mut self,
        table: &str,
        column: &str,
        id: RowUuid,
    ) -> Result<CellRead, Error> {
        let table = self.table(table)?;
        let column = table
            .column(column)
            .ok_or_else(|| unsupported("unknown correlation column"))?;
        let source = self.source(table)?;
        let id = self.bind(Sql::Blob(id.0.as_bytes().to_vec()));
        let sql = format!(
            "SELECT {} FROM {source} AS t WHERE t.id = {id}",
            column.read_sql(format!("t.{}", quote(&column.stored)))
        );
        Ok(CellRead {
            sql,
            params: self.params,
            ty: column.ty.clone(),
            tags: column.tags.clone(),
        })
    }

    /// A junction traversal from the row of `table` at `alias`: some live
    /// row of the joined table matches its correlations and filters, is
    /// readable by the session, and satisfies its nested joins in turn.
    fn join_exists(
        &mut self,
        join: &crate::query::JoinVia,
        table: &Table,
        alias: &str,
    ) -> Result<String, Error> {
        let target = self.table(&join.table)?;
        let j = self.alias("j");
        let mut conds = vec![format!("({j}._state & {STATE_DELETED}) = 0")];
        if let Some(session) = self.policy {
            conds.push(self.read_policy(target, &j, session)?);
        }
        match join.target {
            JoinTarget::Uncorrelated => {
                if join.source_lookup.is_some() || !join.correlated_filters.is_empty() {
                    return Err(query_error(
                        "an uncorrelated join takes no source lookup or correlations",
                    ));
                }
            }
            JoinTarget::Column | JoinTarget::RowId => {
                let source = match &join.source_lookup {
                    // The value the join matches is a column of the row
                    // the source row references.
                    Some(lookup) => Some({
                        let referenced = self.table(&lookup.table)?;
                        let l = self.alias("l");
                        let mut found = vec![
                            format!("({l}._state & {STATE_DELETED}) = 0"),
                            format!(
                                "{l}.id = {}",
                                column_sql(table, alias, &lookup.row_id_source_column)?
                            ),
                        ];
                        if let Some(session) = self.policy {
                            found.push(self.read_policy(referenced, &l, session)?);
                        }
                        format!(
                            "(SELECT {} FROM {} AS {l} WHERE {})",
                            column_sql(referenced, &l, &lookup.value_column)?,
                            self.source(referenced)?,
                            found.join(" AND ")
                        )
                    }),
                    None => {
                        let column = join.source_column.as_deref().unwrap_or("id");
                        // A forward hop through an array of references: the
                        // joined row is one the array holds.
                        if is_array(table, column) {
                            let id = column_sql(target, &j, &join.on_column)?;
                            conds.push(correlate(table, alias, column, &id)?);
                            None
                        } else {
                            Some(column_sql(table, alias, column)?)
                        }
                    }
                };
                // A reverse hop through an array of references: the joined
                // row's array holds the source row.
                if let Some(source) = source {
                    conds.push(correlate(target, &j, &join.on_column, &source)?);
                }
            }
        }
        for correlation in &join.correlated_filters {
            conds.push(format!(
                "{} = {}",
                column_sql(target, &j, &correlation.join_column)?,
                column_sql(table, alias, &correlation.source_column)?
            ));
        }
        for filter in &join.filters {
            conds.push(self.predicate(filter, target, &j)?);
        }
        for nested in &join.nested_joins {
            conds.push(self.join_exists(nested, target, &j)?);
        }
        Ok(semi_join(format!("{} AS {j}", self.source(target)?), conds))
    }

    /// Root rows an access edge grants to a team reachable from the seed.
    /// The closure is `WITH RECURSIVE` over effective edge rows: `UNION`
    /// dedupes, so a fixpoint terminates on cycles; a depth bound carries
    /// the depth and stops expanding at it.
    fn reachable(
        &mut self,
        via: &crate::query::ReachableVia,
        table: &Table,
        alias: &str,
    ) -> Result<String, Error> {
        if via.access_team_target == JoinTarget::Uncorrelated {
            return Err(unsupported("uncorrelated reachability"));
        }
        let access = self.table(&via.access_table)?;
        let edges = self.table(&via.edge_table)?;
        let r = self.alias("reach");
        // The initial frontier: the seed rows' team column, or one value.
        let seed = match &via.seed {
            Some(seed) => {
                let seeds = self.table(&seed.table)?;
                let s = self.alias("s");
                let mut conds = vec![format!("({s}._state & {STATE_DELETED}) = 0")];
                if let Some(session) = self.policy {
                    conds.push(self.read_policy(seeds, &s, session)?);
                }
                match (&seed.user_column, &seed.user_claim) {
                    (None, None) => {}
                    (Some(column), Some(claim)) => {
                        let value = self.claims.claim(claim);
                        let Some(value) = self.present(value)?.sql().map(str::to_owned) else {
                            return Ok("0".to_owned());
                        };
                        conds.push(format!("{} = {value}", column_sql(seeds, &s, column)?));
                    }
                    _ => {
                        return Err(query_error(
                            "a reachability seed names a user column without a claim",
                        ));
                    }
                }
                for filter in &seed.filters {
                    conds.push(self.predicate(filter, seeds, &s)?);
                }
                format!(
                    "SELECT {} AS team FROM {} AS {s} WHERE {}",
                    column_sql(seeds, &s, &seed.team_column)?,
                    self.source(seeds)?,
                    conds.join(" AND ")
                )
            }
            None => match self.operand(&via.from, table, alias)? {
                Term::Missing | Term::NaN => return Ok("0".to_owned()),
                term => format!("SELECT {} AS team", term.sql().expect("present")),
            },
        };
        let e = self.alias("e");
        let mut step = vec![format!("({e}._state & {STATE_DELETED}) = 0")];
        if let Some(session) = self.policy {
            step.push(self.read_policy(edges, &e, session)?);
        }
        for filter in &via.edge_filters {
            step.push(self.predicate(filter, edges, &e)?);
        }
        let member = column_sql(edges, &e, &via.edge_member_column)?;
        let parent = column_sql(edges, &e, &via.edge_parent_column)?;
        let edge_source = self.source(edges)?;
        let cte = match via.bound {
            crate::query::RecursionBound::Fixpoint => format!(
                "{r}(team) AS ({seed} UNION SELECT {parent} FROM {edge_source} AS {e} \
                 JOIN {r} ON {member} = {r}.team WHERE {})",
                and(&step)
            ),
            crate::query::RecursionBound::MaxDepth(depth) => {
                step.push(format!("{r}.d < {depth}"));
                format!(
                    "{r}(team, d) AS (SELECT team, 0 FROM ({seed}) UNION \
                     SELECT {parent}, {r}.d + 1 \
                     FROM {edge_source} AS {e} JOIN {r} ON {member} = {r}.team WHERE {})",
                    and(&step)
                )
            }
        };
        let a = self.alias("a");
        let mut conds = vec![
            format!("({a}._state & {STATE_DELETED}) = 0"),
            format!(
                "{} = {alias}.id",
                column_sql(access, &a, &via.access_row_column)?
            ),
            format!(
                "{} IN (SELECT team FROM {r})",
                column_sql(access, &a, &via.access_team_column)?
            ),
        ];
        if let Some(session) = self.policy {
            conds.push(self.read_policy(access, &a, session)?);
        }
        for filter in &via.access_filters {
            conds.push(self.predicate(filter, access, &a)?);
        }
        Ok(format!(
            "EXISTS (WITH RECURSIVE {cte} SELECT 1 FROM {} AS {a} WHERE {})",
            self.source(access)?,
            conds.join(" AND ")
        ))
    }

    // ---- query predicates ----------------------------------------------

    fn operand(&mut self, operand: &Operand, table: &Table, alias: &str) -> Result<Term, Error> {
        match operand {
            Operand::Column(column) => self.column_term(table, alias, column),
            Operand::Param(name) => {
                let value = self
                    .binding
                    .get(name)
                    .ok_or_else(|| query_error(format!("parameter `{name}` is not bound")))?
                    .clone();
                self.value_term(&value)
            }
            Operand::Claim(key) => {
                let value = self.claims.claim(key);
                self.present(value)
            }
            Operand::Literal(value) => self.value_term(value),
            // Only Jazz's lowering of policies makes one; a query naming
            // one (an application's or a peer's) is refused.
            Operand::TableIdentity(_) => Err(query_error(
                "a table identity is not supported in a query: only a policy's \
                 `table_id('…')` names one",
            )),
        }
    }

    fn predicate(
        &mut self,
        predicate: &Predicate,
        table: &Table,
        alias: &str,
    ) -> Result<String, Error> {
        Ok(match predicate {
            Predicate::All(children) => {
                let parts = children
                    .iter()
                    .map(|child| self.predicate(child, table, alias))
                    .collect::<Result<Vec<_>, _>>()?;
                and(&parts)
            }
            Predicate::Any(children) => {
                let parts = children
                    .iter()
                    .map(|child| self.predicate(child, table, alias))
                    .collect::<Result<Vec<_>, _>>()?;
                or(&parts)
            }
            Predicate::Not(child) => format!(
                "(NOT COALESCE({}, 0))",
                self.predicate(child, table, alias)?
            ),
            Predicate::Eq(l, r) => {
                let sql = self.cmp2(CmpOp::Eq, l, r, table, alias)?;
                if is_id(l) || is_id(r) {
                    whole_key(table, alias, sql)
                } else {
                    sql
                }
            }
            Predicate::Ne(l, r) => self.cmp2(CmpOp::Ne, l, r, table, alias)?,
            Predicate::Lt(l, r) => self.cmp2(CmpOp::Lt, l, r, table, alias)?,
            Predicate::Lte(l, r) => self.cmp2(CmpOp::Le, l, r, table, alias)?,
            Predicate::Gt(l, r) => self.cmp2(CmpOp::Gt, l, r, table, alias)?,
            Predicate::Gte(l, r) => self.cmp2(CmpOp::Ge, l, r, table, alias)?,
            Predicate::In(left, options) => {
                let id = is_id(left);
                if let Operand::Column(column) = left {
                    for option in options {
                        check_candidate(table, column, option)?;
                    }
                }
                let ty = match left {
                    Operand::Column(column) => table.column_type(column).cloned(),
                    _ => None,
                };
                let left = self.operand(left, table, alias)?;
                let options = options
                    .iter()
                    .map(|option| self.operand_as(option, ty.as_ref(), table, alias))
                    .collect::<Result<Vec<_>, _>>()?;
                let sql = self.in_list(left, options)?;
                if id {
                    whole_key(table, alias, sql)
                } else {
                    sql
                }
            }
            Predicate::Contains(l, r) => {
                if let Operand::Column(column) = l {
                    check_haystack(table, column)?;
                }
                let array = matches!(l, Operand::Column(column) if is_array(table, column));
                let l = self.operand(l, table, alias)?;
                let r = self.operand(r, table, alias)?;
                if array {
                    self.array_contains(l, r)
                } else {
                    self.contains(l, r)
                }
            }
            Predicate::StartsWith(l, r) | Predicate::EndsWith(l, r) => {
                if let Operand::Column(column) = l {
                    check_affix_text(table, column)?;
                }
                let end = matches!(predicate, Predicate::EndsWith(..));
                let l = self.operand(l, table, alias)?;
                let r = self.operand(r, table, alias)?;
                self.affix(l, r, end)
            }
            Predicate::IsNull(operand) => match self.operand(operand, table, alias)? {
                Term::Missing => "1".to_owned(),
                Term::NaN => "0".to_owned(),
                term => format!("({} IS NULL)", term.sql().expect("present")),
            },
            Predicate::Removed(removed) => match *removed {},
        })
    }

    fn cmp2(
        &mut self,
        op: CmpOp,
        left: &Operand,
        right: &Operand,
        table: &Table,
        alias: &str,
    ) -> Result<String, Error> {
        let (left_operand, right_operand) = (left, right);
        let (left, right) = match (left, right) {
            (Operand::Column(column), other) => (
                self.operand(left, table, alias)?,
                self.operand_as(other, table.column_type(column), table, alias)?,
            ),
            (other, Operand::Column(column)) => (
                self.operand_as(other, table.column_type(column), table, alias)?,
                self.operand(right, table, alias)?,
            ),
            _ => (
                self.operand(left, table, alias)?,
                self.operand(right, table, alias)?,
            ),
        };
        if self.capture_pins && matches!(op, CmpOp::Eq) {
            let pinned = match (left_operand, right_operand) {
                (Operand::Column(column), other) | (other, Operand::Column(column))
                    if !matches!(other, Operand::Column(_)) =>
                {
                    Some(column)
                }
                _ => None,
            };
            if let Some(column) = pinned.filter(|column| pinnable(table, column)) {
                let (column_term, value) = match (&left, &right) {
                    (Term::Sql(sql), value @ Term::Bound(..))
                    | (value @ Term::Bound(..), Term::Sql(sql)) => (Some(sql), value),
                    _ => (None, &Term::Missing),
                };
                if let (Some(sql), Term::Bound(placeholder, _)) = (column_term, value)
                    && *sql == column_sql(table, alias, column)?
                    && !self.pins.iter().any(|(pinned, _)| pinned == sql)
                {
                    self.pins.push((sql.clone(), placeholder.clone()));
                }
            }
        }
        self.cmp(op, left, right)
    }

    /// [`Self::operand`] compared with a column of type `ty`: a provider
    /// claim converts as [`claim_as`] says, as it does in a policy.
    fn operand_as(
        &mut self,
        operand: &Operand,
        ty: Option<&ValueType>,
        table: &Table,
        alias: &str,
    ) -> Result<Term, Error> {
        match (operand, ty) {
            (Operand::Claim(key), Some(ty)) if is_provider_claim_key(key) => {
                let value = self.claims.claim(key).and_then(|value| claim_as(ty, value));
                self.present(value)
            }
            _ => self.operand(operand, table, alias),
        }
    }

    // ---- policies -------------------------------------------------------

    /// Read access at the cut, plus permission to return the version
    /// today. Policy evidence is read at the cut without another gate.
    pub(crate) fn read_policy(
        &mut self,
        table: &Table,
        alias: &str,
        session: &Session,
    ) -> Result<String, Error> {
        let read = self.operation_policy(table, Operation::Select, alias, session)?;
        let Some(cut) = &self.cut else {
            return Ok(read);
        };
        if session.system || self.in_history_gate || !cut.gates_history() {
            return Ok(read);
        }
        // A composed as_of view already gated each physical branch in source().
        if cut.kind == CutKind::AsOf
            && !table.branch_by.is_empty()
            && self.view.as_ref().is_some_and(|view| view.base.is_some())
        {
            return Ok(read);
        }
        Ok(match self.history_gate(table, alias, session)? {
            Some(gate) => format!("({read} AND {gate})"),
            None => read,
        })
    }

    /// An as_of read checks the current read policy for a version that
    /// is still current, and the history rule for a version replaced by
    /// a later write on the same branch (INV-TIME-2).
    pub(crate) fn history_gate(
        &mut self,
        table: &Table,
        version: &str,
        session: &Session,
    ) -> Result<Option<String>, Error> {
        let as_of = self
            .cut
            .as_ref()
            .is_some_and(|cut| cut.kind == CutKind::AsOf);
        let rule = &self
            .schema
            .policy_schema()
            .by_stored(&table.stored)
            .unwrap_or(table)
            .policies
            .history;
        if !as_of && matches!(rule, HistoryPolicy::All) {
            return Ok(None);
        }
        let gate = if !as_of && matches!(rule, HistoryPolicy::None) {
            "0".to_owned()
        } else {
            let current = self.alias("hc");
            let name = quote(&table.stored);
            let cut = self.cut.take();
            let settled_only = std::mem::replace(&mut self.settled_only, false);
            let in_gate = std::mem::replace(&mut self.in_history_gate, true);
            let condition = self
                .history_policy(table, &current, version, session)
                .and_then(|history| {
                    if !as_of {
                        return Ok(history);
                    }
                    let read =
                        self.operation_policy(table, Operation::Select, &current, session)?;
                    Ok(format!(
                        "CASE WHEN {current}._clock = {version}._clock THEN ({read}) \
                         WHEN {current}._clock > {version}._clock THEN ({history}) ELSE 0 END"
                    ))
                });
            self.cut = cut;
            self.settled_only = settled_only;
            self.in_history_gate = in_gate;
            format!(
                "EXISTS (SELECT 1 FROM {name} AS {current} WHERE {current}.id = {version}.id \
                 AND {current}._branch = {version}._branch AND ({}))",
                condition?
            )
        };
        if as_of {
            Ok(Some(gate))
        } else {
            let next = self.next_accepted_version(table, version);
            Ok(Some(format!("({next} IS NULL OR {gate})")))
        }
    }

    /// The position of the next accepted version of the row version at
    /// `version` in its branch (in the current table or its history), or
    /// NULL while none follows it.
    fn next_accepted_version(&mut self, table: &Table, version: &str) -> String {
        let name = quote(&table.stored);
        let history = quote(&format!("{}__h", table.stored));
        let settled = self.bind(Sql::Integer(Pos::SETTLED.t()));
        let later = |source: &str| {
            format!(
                "(SELECT MIN(n._clock) FROM {source} AS n WHERE n.id = {version}.id \
                 AND n._branch = {version}._branch AND n._clock > {version}._clock \
                 AND n._clock <= {settled})"
            )
        };
        let (current, superseded) = (later(&name), later(&history));
        format!("COALESCE(MIN({current}, {superseded}), {current}, {superseded})")
    }

    /// The history rule of `table` (SPEC 7.6) for the version at
    /// `version`, whose current row is at `alias`, as `session`: `1` when
    /// every version passes. An omitted rule is
    /// `allOf(hasCurrentAccess(), hasHistoricalAccess())`.
    pub(crate) fn history_policy(
        &mut self,
        table: &Table,
        alias: &str,
        version: &str,
        session: &Session,
    ) -> Result<String, Error> {
        if session.system {
            return Ok("1".to_owned());
        }
        self.under_policy_schema(table, |ctx, table| match &table.policies.history {
            HistoryPolicy::None => Ok("0".to_owned()),
            HistoryPolicy::All => Ok("1".to_owned()),
            HistoryPolicy::Omitted => {
                let rule = HistoryPolicy::current_and_historical_access();
                let outer = ctx.history_version.replace(version.to_owned());
                let compiled =
                    ctx.policy_expr(&rule, table, alias, None, session, DEFAULT_INHERITS_DEPTH);
                ctx.history_version = outer;
                compiled
            }
            HistoryPolicy::Rule(rule) => {
                let outer = ctx.history_version.replace(version.to_owned());
                let compiled =
                    ctx.policy_expr(rule, table, alias, None, session, DEFAULT_INHERITS_DEPTH);
                ctx.history_version = outer;
                compiled
            }
        })
    }

    /// `expr` held for the version being listed (at `history_version`)
    /// at an end of the span it was current over (SPEC 7.6, 19.9): its
    /// own position; the last position before the next accepted version
    /// of its row in its branch; or, while it has none, now. At each end
    /// the row is the version itself and every other row is read as of
    /// that position. That position replaces any cut's, a frozen branch
    /// base's included: history over a branch base is refused for now
    /// (`history_source`), and supporting it means reading the base as of
    /// the earlier of the two.
    fn at_version(
        &mut self,
        expr: &PolicyExpr,
        table: &Table,
        outer: Option<(&Table, &str)>,
        session: &Session,
        depth: usize,
    ) -> Result<String, Error> {
        let version = self
            .history_version
            .clone()
            .expect("past is compiled in a history rule");
        let next = self.next_accepted_version(table, &version);
        let at = |ctx: &mut Self, seq: Option<String>| -> Result<String, Error> {
            let cut = std::mem::replace(&mut ctx.cut, seq.as_ref().map(|_| Cut::default()));
            let settled_only = std::mem::replace(&mut ctx.settled_only, false);
            let cut_seq = std::mem::replace(&mut ctx.cut_seq_sql, seq);
            ctx.in_past = true;
            let compiled = ctx.policy_expr(expr, table, &version, outer, session, depth);
            ctx.in_past = false;
            ctx.cut = cut;
            ctx.settled_only = settled_only;
            ctx.cut_seq_sql = cut_seq;
            compiled
        };
        let own = at(self, Some(format!("{version}._clock")))?;
        let last = at(self, Some(format!("({next}) - 1")))?;
        let now = at(self, None)?;
        Ok(format!(
            "(COALESCE({own}, 0) OR ({next} IS NOT NULL AND COALESCE({last}, 0)) \
             OR ({next} IS NULL AND COALESCE({now}, 0)))"
        ))
    }

    pub(crate) fn operation_policy(
        &mut self,
        table: &Table,
        operation: Operation,
        alias: &str,
        session: &Session,
    ) -> Result<String, Error> {
        if session.system {
            return Ok("1".to_owned());
        }
        self.under_policy_schema(table, |ctx, table| match table.policy(operation) {
            None => Ok("0".to_owned()),
            Some(policy) => {
                ctx.policy_expr(policy, table, alias, None, session, DEFAULT_INHERITS_DEPTH)
            }
        })
    }

    /// Compile a policy of `table` under the schema whose names its policies
    /// use (see [`Schema::policies_from`]); its SQL reads the same stored
    /// rows either way.
    fn under_policy_schema(
        &mut self,
        table: &Table,
        body: impl FnOnce(&mut Self, &Table) -> Result<String, Error>,
    ) -> Result<String, Error> {
        let Some(current) = self.schema.policies_from.as_deref() else {
            return body(self, table);
        };
        let Some(governing) = current.by_stored(&table.stored) else {
            return Ok("0".to_owned());
        };
        let own = std::mem::replace(&mut self.schema, current);
        let result = body(self, governing);
        self.schema = own;
        result
    }

    /// A specific policy clause (e.g. UPDATE's WITH CHECK) at `alias`.
    pub(crate) fn policy_clause(
        &mut self,
        policy: Option<&PolicyExpr>,
        table: &Table,
        alias: &str,
        session: &Session,
    ) -> Result<String, Error> {
        if session.system {
            return Ok("1".to_owned());
        }
        self.under_policy_schema(table, |ctx, table| match policy {
            None => Ok("0".to_owned()),
            Some(policy) => {
                ctx.policy_expr(policy, table, alias, None, session, DEFAULT_INHERITS_DEPTH)
            }
        })
    }

    fn policy_value(
        &mut self,
        value: &PolicyValue,
        outer: Option<(&Table, &str)>,
        session: &Session,
    ) -> Result<Term, Error> {
        match value {
            PolicyValue::Literal(value) => self.value_term(&public_value(value)?),
            PolicyValue::SessionRef(path)
                if path.first().map(String::as_str) == Some("__jazz_outer_row") =>
            {
                let (table, alias) =
                    outer.ok_or_else(|| query_error("outer row reference outside EXISTS"))?;
                let column = path
                    .get(1)
                    .ok_or_else(|| query_error("outer row reference without a column"))?;
                self.pinned_term(table, alias, column)
            }
            PolicyValue::SessionRef(path) => {
                let value = session.resolve(path);
                self.present(value)
            }
            PolicyValue::TableIdentity { table } => self.table_identity(table),
        }
    }

    /// Table `name`'s catalogue identity, a `uuid`, or no value while this
    /// store does not know it (counted in `unknown_identities`). It reads
    /// no rows, so the table is no dependency.
    fn table_identity(&mut self, name: &str) -> Result<Term, Error> {
        let stored = &self.schema.table(name)?.stored;
        let identity = self
            .namespace
            .map(|namespace| Value::Uuid(crate::names::identity(namespace, stored, None)));
        if identity.is_none() {
            self.unknown_identities += 1;
        }
        self.present(identity)
    }

    /// A policy's conditions read rows as evidence, never shipped to the
    /// reader, so no history rule gates them (SPEC 7.6, "Reads of the
    /// past"): a frozen base judges a row by the evidence at its cut, as a
    /// snapshot read does.
    fn policy_expr(
        &mut self,
        policy: &PolicyExpr,
        table: &Table,
        alias: &str,
        outer: Option<(&Table, &str)>,
        session: &Session,
        depth: usize,
    ) -> Result<String, Error> {
        let gated = std::mem::replace(&mut self.in_history_gate, true);
        let compiled = self.policy_expr_body(policy, table, alias, outer, session, depth);
        self.in_history_gate = gated;
        compiled
    }

    fn policy_expr_body(
        &mut self,
        policy: &PolicyExpr,
        table: &Table,
        alias: &str,
        outer: Option<(&Table, &str)>,
        session: &Session,
        depth: usize,
    ) -> Result<String, Error> {
        let recurse = |ctx: &mut Self, policy: &PolicyExpr| {
            ctx.policy_expr(policy, table, alias, outer, session, depth)
        };
        Ok(match policy {
            PolicyExpr::True => "1".to_owned(),
            PolicyExpr::False => "0".to_owned(),
            // `hasCurrentAccess()`: this table's read policy, on the row
            // the rule is evaluated on.
            PolicyExpr::SelfRead if self.history_version.is_some() => {
                match table.policy(Operation::Select) {
                    None => "0".to_owned(),
                    Some(read) => recurse(self, read)?,
                }
            }
            PolicyExpr::AtVersion(inner) if self.history_version.is_some() => {
                if self.in_past {
                    return Err(query_error(
                        "a readHistory rule cannot nest past or hasHistoricalAccess() inside past",
                    ));
                }
                self.at_version(inner, table, outer, session, depth)?
            }
            PolicyExpr::SelfRead | PolicyExpr::AtVersion(_) => {
                return Err(query_error(
                    "hasCurrentAccess(), hasHistoricalAccess(), now and past are only \
                     allowed in a readHistory rule",
                ));
            }
            PolicyExpr::And(parts) => {
                let parts = parts
                    .iter()
                    .map(|p| recurse(self, p))
                    .collect::<Result<Vec<_>, _>>()?;
                and(&parts)
            }
            PolicyExpr::Or(parts) => {
                let parts = parts
                    .iter()
                    .map(|p| recurse(self, p))
                    .collect::<Result<Vec<_>, _>>()?;
                or(&parts)
            }
            PolicyExpr::Not(inner) => {
                let unknown = self.unknown_identities;
                let inner = recurse(self, inner)?;
                if self.unknown_identities > unknown {
                    // Its operand compares with an identity this store does
                    // not know: false, not the negation of a comparison
                    // that held for no row.
                    "0".to_owned()
                } else {
                    format!("(NOT COALESCE({inner}, 0))")
                }
            }
            PolicyExpr::Cmp {
                column,
                op,
                value: PolicyValue::SessionRef(path),
            } if crate::values::author_record(column).is_some()
                && matches!(path.first().map(String::as_str), Some("user" | "identity")) =>
            {
                self.author_cmp(table, alias, column, op, path, session)?
            }
            PolicyExpr::Cmp {
                column,
                op,
                value: PolicyValue::SessionRef(path),
            } if is_claim(path) => {
                let left = self.pinned_term(table, alias, column)?;
                let right = self.claim_term(session, path, table.column_type(column))?;
                self.cmp(op.clone(), left, right)?
            }
            PolicyExpr::Cmp { column, op, value } => {
                let left = self.pinned_term(table, alias, column)?;
                let right = self.policy_value(value, outer, session)?;
                self.cmp(op.clone(), left, right)?
            }
            PolicyExpr::SessionCmp { path, op, value } => {
                refuse_removed_auth_mode(path, std::slice::from_ref(value))?;
                let right = public_value(value)?;
                let left = self.claim_term(session, path, literal_type(&right).as_ref())?;
                let right = self.value_term(&right)?;
                self.cmp(op.clone(), left, right)?
            }
            PolicyExpr::IsNull { column } => {
                format!("({} IS NULL)", column_sql(table, alias, column)?)
            }
            PolicyExpr::IsNotNull { column } => {
                format!("({} IS NOT NULL)", column_sql(table, alias, column)?)
            }
            PolicyExpr::SessionIsNull { path } => bool_sql(session.is_null(path)),
            PolicyExpr::SessionIsNotNull { path } => bool_sql(session.is_not_null(path)),
            PolicyExpr::Contains { column, value } => {
                let left = self.column_term(table, alias, column)?;
                let right = match value {
                    // An array column holds elements of its element type; a
                    // text column contains text.
                    PolicyValue::SessionRef(path) if is_claim(path) => {
                        let ty = match table.column_type(column).map(unwrap_nullable_type) {
                            Some(ValueType::Array(element)) => Some(element.as_ref().clone()),
                            Some(_) => Some(ValueType::String),
                            None => None,
                        };
                        self.claim_term(session, path, ty.as_ref())?
                    }
                    // A function's argument: never a pin (see `pinned_term`).
                    value => self.unpinned(|ctx| ctx.policy_value(value, outer, session))?,
                };
                if is_array(table, column) {
                    self.array_contains(left, right)
                } else {
                    self.contains(left, right)
                }
            }
            PolicyExpr::In {
                column,
                session_path,
            } => {
                let left = self.pinned_term(table, alias, column)?;
                let values = match (session.resolve(session_path), table.column_type(column)) {
                    (Some(claim), Some(ty)) if is_claim(session_path) => claims_as(ty, claim),
                    (Some(Value::Array(values)), _) => values,
                    (Some(value), _) => vec![value],
                    (None, _) => Vec::new(),
                };
                let options = values
                    .iter()
                    .map(|value| self.value_term(value))
                    .collect::<Result<Vec<_>, _>>()?;
                self.in_list(left, options)?
            }
            PolicyExpr::InList { column, values } => {
                let left = self.pinned_term(table, alias, column)?;
                let ty = table.column_type(column);
                let options = values
                    .iter()
                    .map(|value| match value {
                        PolicyValue::SessionRef(path) if is_claim(path) => {
                            self.claim_term(session, path, ty)
                        }
                        value => self.policy_value(value, outer, session),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                self.in_list(left, options)?
            }
            PolicyExpr::SessionInList { path, values } => {
                refuse_removed_auth_mode(path, values)?;
                let values = values
                    .iter()
                    .map(public_value)
                    .collect::<Result<Vec<_>, _>>()?;
                // A claim compares with each literal as that literal's type:
                // one IN per type, OR-ed. A literal without one compares
                // with the claim as it is.
                let mut groups: Vec<(Option<ValueType>, Vec<&Value>)> = Vec::new();
                for value in &values {
                    let ty = literal_type(value);
                    match groups.iter_mut().find(|(group, _)| *group == ty) {
                        Some((_, members)) => members.push(value),
                        None => groups.push((ty, vec![value])),
                    }
                }
                let mut parts = Vec::with_capacity(groups.len());
                for (ty, members) in groups {
                    let left = self.claim_term(session, path, ty.as_ref())?;
                    let options = members
                        .into_iter()
                        .map(|value| self.value_term(value))
                        .collect::<Result<Vec<_>, _>>()?;
                    parts.push(self.in_list(left, options)?);
                }
                or(&parts)
            }
            // Both sides are known at compile time: an array claim holds the
            // value, or a text claim contains it.
            PolicyExpr::SessionContains { path, value } => {
                refuse_removed_auth_mode(path, std::slice::from_ref(value))?;
                let needle = public_value(value)?;
                // A claim element compares as the literal's type, as
                // everywhere else ([`claim_as`]); the session's own values
                // as they are.
                let ty = literal_type(&needle).filter(|_| is_claim(path));
                let holds = |item: &Value| match (&ty, unwrap_nullable(item.clone())) {
                    (_, None) => false,
                    (Some(ty), Some(item)) => {
                        claim_as(ty, item).is_some_and(|item| same_sql(&item, &needle))
                    }
                    (None, Some(item)) => match (&item, &needle) {
                        (Value::Uuid(u), Value::String(s)) | (Value::String(s), Value::Uuid(u)) => {
                            u.to_string() == *s
                        }
                        (a, b) => a == b,
                    },
                };
                bool_sql(match session.resolve(path) {
                    Some(Value::Array(items)) => items.iter().any(holds),
                    Some(Value::String(text)) => match &needle {
                        Value::String(part) => text.contains(part.as_str()),
                        _ => false,
                    },
                    _ => false,
                })
            }
            // Policy EXISTS reads its table as raw evidence: the dependency
            // table's own policy is not composed in (INV-RLS-21).
            PolicyExpr::Exists {
                table: target,
                condition,
            } => {
                let target = self.table(target)?;
                let e = self.alias("e");
                let inner =
                    self.policy_expr(condition, target, &e, Some((table, alias)), session, depth)?;
                semi_join(
                    format!("{} AS {e}", self.rule_source(target, &e, &[&inner])?),
                    vec![format!("({e}._state & {STATE_DELETED}) = 0"), inner],
                )
            }
            // The relation's outer row is the row under check, also inside
            // an EXISTS over another table (as `__jazz_outer_row` is).
            PolicyExpr::ExistsRel { rel } => {
                let (table, alias) = outer.unwrap_or((table, alias));
                self.exists_rel(rel, table, alias, session)?
            }
            PolicyExpr::Inherits {
                operation,
                via_column,
                max_depth,
            } => {
                let depth = max_depth.unwrap_or(depth).min(depth);
                if depth == 0 {
                    return Ok("0".to_owned());
                }
                let target_name = table.references.get(via_column).ok_or_else(|| {
                    query_error(format!(
                        "INHERITS via `{via_column}`, which is not a reference"
                    ))
                })?;
                let target = self.table(target_name)?;
                if let Some(chain) = recursive_base(table, target, *operation, via_column) {
                    // Distance n is checked with depth - n left, so the
                    // hop below the first stops at its own bound.
                    let bound = depth.min(chain.depth.map_or(usize::MAX, |d| d.saturating_add(1)));
                    return self
                        .ancestor_closure(target, alias, via_column, &chain, bound, session);
                }
                let p = self.alias("p");
                let inner = match target.policy(*operation) {
                    None => "0".to_owned(),
                    Some(policy) => {
                        self.policy_expr(policy, target, &p, None, session, depth - 1)?
                    }
                };
                // An array reference inherits from any row it names.
                let on = self.join_key((target, &p, "id"), (table, alias, via_column))?;
                semi_join(
                    format!("{} AS {p}", self.rule_source(target, &p, &[&on, &inner])?),
                    vec![on, format!("({p}._state & {STATE_DELETED}) = 0"), inner],
                )
            }
            PolicyExpr::InheritsReferencing {
                operation,
                source_table,
                via_column,
                max_depth,
            } => {
                let depth = max_depth.unwrap_or(depth).min(depth);
                if depth == 0 {
                    return Ok("0".to_owned());
                }
                let source = self.table(source_table)?;
                let s = self.alias("s");
                let inner = match source.policy(*operation) {
                    None => "0".to_owned(),
                    Some(policy) => {
                        self.policy_expr(policy, source, &s, None, session, depth - 1)?
                    }
                };
                // An array reference grants when it lists the row's id.
                let on = correlate(source, &s, via_column, &format!("{alias}.id"))?;
                semi_join(
                    format!("{} AS {s}", self.rule_source(source, &s, &[&on, &inner])?),
                    vec![on, format!("({s}._state & {STATE_DELETED}) = 0"), inner],
                )
            }
            PolicyExpr::InheritsFrom {
                operation,
                table_column,
                id_column,
                tables,
                branch_column,
            } => self.inherits_from(
                table,
                alias,
                *operation,
                (table_column, id_column, branch_column.as_deref()),
                tables,
                session,
            )?,
            // The unit's fresh inserts into the `Exists`'s table, each on
            // its own branch: a row read through the cut is one of them only
            // once it is grounded, so the node never grants on a row that is
            // not yet evidence.
            PolicyExpr::InsertedByThisTransaction => {
                match (outer, self.cut.as_ref().map(|cut| cut.inserted.clone())) {
                    (Some(_), Some(inserted)) => match inserted.rows(&table.stored) {
                        rows if !rows.is_empty() => {
                            let rows = if rows.len() > BOUND_LIST_MAX {
                                let pairs: Vec<serde_json::Value> = rows
                                    .iter()
                                    .map(|(id, key)| serde_json::json!([hex(id), hex(key)]))
                                    .collect();
                                let array = self.bind(Sql::Text(
                                    serde_json::Value::Array(pairs).to_string().into_bytes(),
                                ));
                                format!(
                                    "SELECT unhex(json_extract(value, '$[0]')), \
                                     unhex(json_extract(value, '$[1]')) FROM json_each({array})"
                                )
                            } else {
                                let pairs = rows
                                    .iter()
                                    .map(|(id, key)| {
                                        let id = self.bind(Sql::Blob(id.to_vec()));
                                        let key = self.bind(Sql::Blob(key.clone()));
                                        format!("({id}, {key})")
                                    })
                                    .collect::<Vec<_>>()
                                    .join(", ");
                                format!("VALUES {pairs}")
                            };
                            format!("(({alias}.id, {alias}._branch) IN ({rows}))")
                        }
                        _ => "0".to_owned(),
                    },
                    _ => "0".to_owned(),
                }
            }
        })
    }

    /// [`PolicyExpr::InheritsFrom`] on the row at `alias` of `table`: for
    /// some candidate `T`, `table_column` is `T`'s identity and the live
    /// row of `T` whose id is `id_column` passes `T`'s `operation` policy,
    /// compiled as a direct check of that row (full depth). `Update` is
    /// both clauses, as a save that changes nothing: `USING` and
    /// (`WITH CHECK`, or `USING` without one). With a branch column, only
    /// the candidate row on the branch it names counts.
    fn inherits_from(
        &mut self,
        table: &Table,
        alias: &str,
        operation: Operation,
        (table_column, id_column, branch_column): (&str, &str, Option<&str>),
        tables: &[String],
        session: &Session,
    ) -> Result<String, Error> {
        if self.in_inherits_from {
            return Err(unsupported(
                "an `InheritsFrom` policy inside a table policy an `InheritsFrom` reads",
            ));
        }
        let mut arms = Vec::with_capacity(tables.len());
        for name in tables {
            let target = self.table(name)?;
            let left = self.column_term(table, alias, table_column)?;
            let right = self.table_identity(name)?;
            let named = self.cmp(CmpOp::Eq, left, right)?;
            let p = self.alias("p");
            self.in_inherits_from = true;
            let compiled = target
                .inherited_clauses(operation)
                .map(|clause| match clause {
                    None => Ok("0".to_owned()),
                    Some(policy) => {
                        self.policy_expr(policy, target, &p, None, session, DEFAULT_INHERITS_DEPTH)
                    }
                })
                .collect::<Result<Vec<_>, _>>();
            self.in_inherits_from = false;
            let mut conds = vec![
                self.join_key((target, &p, "id"), (table, alias, id_column))?,
                format!("({p}._state & {STATE_DELETED}) = 0"),
            ];
            // The row of that id on the named branch only (E2EE R19): the
            // column holds the candidate's branch key as its `_branch`.
            if let Some(branch) = branch_column {
                conds.push(format!(
                    "{p}._branch = {}",
                    column_sql(table, alias, branch)?
                ));
            }
            conds.extend(compiled?);
            let read_by = conds.iter().map(String::as_str).collect::<Vec<_>>();
            let source = self.rule_source(target, &p, &read_by)?;
            arms.push(and(&[named, semi_join(format!("{source} AS {p}"), conds)]));
        }
        Ok(or(&arms))
    }

    /// A row's ancestors through its own reference `via`, up to `bound`
    /// hops (each taken from an alive row meeting the chain's guards), any
    /// of which (alive) meets one of its base disjuncts: a parent chain's
    /// policy as one `WITH RECURSIVE` closure, not one nested EXISTS per
    /// level (Durable Object SQLite caps expression depth at 100). The
    /// caller checked the first hop's guards. `UNION` dedupes, so a cycle
    /// terminates.
    fn ancestor_closure(
        &mut self,
        table: &Table,
        alias: &str,
        via: &str,
        chain: &ParentChain<'_>,
        bound: usize,
        session: &Session,
    ) -> Result<String, Error> {
        let c = self.alias("anc");
        let p = self.alias("p");
        let a = self.alias("a");
        let seed = column_sql(table, alias, via)?;
        let parent = column_sql(table, &p, via)?;
        let mut step = vec![
            format!("({p}._state & {STATE_DELETED}) = 0"),
            format!("{c}.d < {bound}"),
        ];
        for guard in &chain.guards {
            step.push(self.policy_expr(guard, table, &p, None, session, 0)?);
        }
        let step = and(&step);
        let hop = |from: &str| {
            format!("SELECT {parent}, {c}.d + 1 FROM {from} ON {p}.id = {c}.id WHERE {step}")
        };
        let base = chain
            .base
            .iter()
            .map(|part| self.policy_expr(part, table, &a, None, session, 0))
            .collect::<Result<Vec<_>, _>>()?;
        // Known never to hold, as for a claim the reader lacks: said outside
        // the chain, which SQLite then skips.
        let never = if base.iter().all(|part| part == "0") {
            "0 AND "
        } else {
            ""
        };
        let base = or(&base);
        let live = format!("({a}._state & {STATE_DELETED}) = 0 AND {base}");
        let steps = self.past_by_id(table, &p, &[&parent, &step]);
        let last = self.past_by_id(table, &a, &[&base]);
        let (steps, reached) = match (steps, last) {
            // SQLite takes the parts of a `UNION ALL` apart and would make the
            // chain for each. An `EXISTS` around them would make it once, but
            // nest the rule deeper than the form for any table does. So the
            // chain looks itself, and a row that passes adds one at no depth,
            // whose id no row has. That makes five parts, the most managed
            // storage takes in one statement's `UNION`, whatever the rule.
            (Some(steps), Some(last)) => {
                let mut chain = Vec::new();
                for rows in [&steps.now, &steps.before] {
                    chain.push(hop(&format!("{c} CROSS JOIN {rows} AS {p}")));
                }
                for rows in [&last.now, &last.before] {
                    chain.push(format!(
                        "SELECT NULL, -1 FROM {c} CROSS JOIN {rows} AS {a} ON {a}.id = {c}.id \
                         WHERE {live}"
                    ));
                }
                (chain.join(" UNION "), format!("{c} WHERE {never}{c}.d < 0"))
            }
            _ => {
                let steps = self.rule_source(table, &p, &[&parent, &step])?;
                let last = self.rule_source(table, &a, &[&base])?;
                (
                    hop(&format!("{steps} AS {p} JOIN {c}")),
                    format!("{last} AS {a} JOIN {c} ON {a}.id = {c}.id WHERE {live}"),
                )
            }
        };
        Ok(format!(
            "EXISTS (WITH RECURSIVE {c}(id, d) AS (SELECT {seed}, 1 UNION {steps}) \
             SELECT 1 FROM {reached})"
        ))
    }

    /// `table`'s rows as of a past position, for a rule that reaches them by
    /// their id: a parent chain reads one row per step, so it seeks each
    /// rather than going through the rows changed since. `None` where it
    /// reads them as any rule does: as they are, for a write check, or
    /// through a branch view.
    ///
    /// SQLite searches neither part of a `UNION ALL` in a recursive step: it
    /// makes all of its rows for every step. So each part takes the step by
    /// itself, joined after the ids (`CROSS JOIN`), or SQLite may go through
    /// all rows and look for each among the ids.
    fn past_by_id(&mut self, table: &Table, alias: &str, conditions: &[&str]) -> Option<Past> {
        let cut = self.cut.clone()?;
        let past = cut.kind == CutKind::AsOf || self.cut_seq_sql.is_some();
        if !self.past_once || !past || (self.view.is_some() && !table.branch_by.is_empty()) {
            return None;
        }
        self.count_form(1);
        let read = self.columns_named(table, alias, conditions);
        let columns = column_list(&read);
        let CutArms { visible, history } = self.cut_arms(table, &columns, Some(cut), None, true)?;
        let now = format!(
            "SELECT {columns} FROM {} WHERE {visible}",
            quote(&table.stored)
        );
        Some(Past {
            now: format!("({now})"),
            before: format!("({history})"),
        })
    }

    // ---- relation IR ----------------------------------------------------

    fn exists_rel(
        &mut self,
        rel: &RelationExpr,
        outer: &Table,
        outer_alias: &str,
        session: &Session,
    ) -> Result<String, Error> {
        // Correlated only by `key = outer row id`, the relation runs once
        // as `outer.id IN (SELECT key ...)`: SQLite materializes an
        // uncorrelated IN list, where an EXISTS re-runs its body (a
        // recursive closure included) for every outer row.
        let key = std::cell::RefCell::new(None);
        let keyed = self.lift_row_keys && outer_key_only(rel);
        let scope = RelScope {
            outer: Some((outer, outer_alias)),
            frontier: None,
            session,
            key: keyed.then_some(&key),
        };
        let mut rel = self.relation(rel, &scope)?;
        let with = if rel.ctes.is_empty() {
            String::new()
        } else {
            format!("WITH RECURSIVE {} ", rel.ctes.join(", "))
        };
        if let Some(key) = key.into_inner() {
            // A NULL key matches no row id, and keeps `IN` two-valued. `IN`
            // compares with the left side's collation, as `=` on the key
            // did: row ids are blobs, which have none.
            rel.wheres.push(format!("{key} IS NOT NULL"));
            let from = self.sources_sql(&rel)?;
            return Ok(format!(
                "{outer_alias}.id IN ({with}SELECT {key} FROM {from} WHERE {})",
                and(&rel.wheres)
            ));
        }
        let from = self.sources_sql(&rel)?;
        Ok(format!(
            "EXISTS ({with}SELECT 1 FROM {from} WHERE {})",
            and(&rel.wheres)
        ))
    }

    fn relation(&mut self, expr: &RelationExpr, scope: &RelScope<'_>) -> Result<Rel, Error> {
        match expr {
            RelationExpr::TableScan { table, alias } => {
                let table = self.table(table)?;
                let r = self.alias("r");
                let sql = match self.evidence_scan.take() {
                    Some(scan) => Some(self.evidence_source(table, scan)?),
                    None if self.keeps_past_rows() => None,
                    None => Some(self.source(table)?),
                };
                Ok(Rel {
                    ctes: Vec::new(),
                    wheres: vec![format!("({r}._state & {STATE_DELETED}) = 0")],
                    from: vec![Src {
                        sql,
                        alias: r,
                        scope: alias.clone().unwrap_or_else(|| table.name.clone()),
                        table: Some(table.name.clone()),
                    }],
                    id: None,
                })
            }
            RelationExpr::Filter { input, predicate } => {
                let mut rel = self.relation(input, scope)?;
                let condition = self.rel_predicate(predicate, &rel, scope)?;
                rel.wheres.push(condition);
                Ok(rel)
            }
            RelationExpr::Join {
                left,
                right,
                on,
                join_kind,
            } => {
                if *join_kind != crate::query::RelationJoinKind::Inner {
                    return Err(unsupported("outer relation joins"));
                }
                let mut left = self.relation(left, scope)?;
                let right = self.relation(right, scope)?;
                let mut conditions = Vec::new();
                for condition in on {
                    conditions.push(format!(
                        "{} = {}",
                        self.resolve(&left, &condition.left)?,
                        self.resolve(&right, &condition.right)?
                    ));
                }
                left.ctes.extend(right.ctes);
                left.from.extend(right.from);
                left.wheres.extend(right.wheres);
                left.wheres.extend(conditions);
                left.id = None;
                Ok(left)
            }
            RelationExpr::Project { input, columns } => {
                let mut rel = self.relation(input, scope)?;
                if let Some(column) = columns.iter().find(|column| column.alias == "id") {
                    rel.id = Some(match &column.expr {
                        RelationProjectExpr::Column(column) => self.resolve(&rel, column)?,
                        RelationProjectExpr::RowId(row) => self.row_id(&rel, *row, scope)?,
                    });
                }
                Ok(rel)
            }
            RelationExpr::Gather {
                seed,
                step,
                frontier_key,
                bound,
                dedupe_key,
            } => {
                let current = RelationKeyRef::RowId(RelationRowIdRef::Current);
                if *frontier_key != current || dedupe_key.iter().any(|key| *key != current) {
                    return Err(unsupported("gather frontiers other than the row id"));
                }
                let g = self.alias("g");
                let seed = self.relation(seed, scope)?;
                let step_scope = RelScope {
                    frontier: Some(format!("{g}.id")),
                    ..*scope
                };
                let mut step = self.relation(step, &step_scope)?;
                // A step reaches rows of the seed's table: when it projects
                // no id, the reached row is the last such source (a hop
                // joined after the edge it walks).
                if step.id.is_none()
                    && let Some(table) = seed.from.first().and_then(|src| src.table.as_ref())
                    && let Some(reached) = step
                        .from
                        .iter()
                        .rev()
                        .find(|src| src.table.as_ref() == Some(table))
                {
                    step.id = Some(format!("{}.id", reached.alias));
                }
                let (max, guard) = match bound {
                    RecursionBound::MaxDepth(depth) => (*depth, false),
                    RecursionBound::Fixpoint => (FIXPOINT_GUARD, true),
                };
                let _ = guard;
                let seed_from = self.sources_sql(&seed)?;
                let step_from = self.sources_sql(&step)?;
                let cte = format!(
                    "{g}(id, d) AS (SELECT {}, 0 FROM {seed_from} WHERE {} \
                     UNION SELECT {}, {g}.d + 1 FROM {g}, {step_from} WHERE {g}.d < {max} AND {})",
                    seed.output_id(),
                    and(&seed.wheres),
                    step.output_id(),
                    and(&step.wheres),
                );
                let mut ctes = seed.ctes;
                ctes.extend(step.ctes);
                ctes.push(cte);
                let a = self.alias("ga");
                Ok(Rel {
                    ctes,
                    wheres: Vec::new(),
                    from: vec![Src {
                        sql: Some(g),
                        alias: a,
                        scope: String::new(),
                        table: None,
                    }],
                    id: None,
                })
            }
            other => Err(unsupported(format!(
                "relation `{}`",
                format!("{other:?}")
                    .split([' ', '{', '('])
                    .next()
                    .unwrap_or("?")
            ))),
        }
    }

    /// The `FROM` list of `rel`, whose conditions and id are complete: they
    /// say which columns a source not yet rendered reads.
    fn sources_sql(&mut self, rel: &Rel) -> Result<String, Error> {
        let mut read_by = rel.wheres.iter().map(String::as_str).collect::<Vec<_>>();
        read_by.extend(rel.id.as_deref());
        let mut sources = Vec::with_capacity(rel.from.len());
        for src in &rel.from {
            let sql = match (&src.sql, &src.table) {
                (Some(sql), _) => sql.clone(),
                (None, Some(table)) => {
                    let table = self.table(table)?;
                    self.rule_source(table, &src.alias, &read_by)?
                }
                (None, None) => return Err(query_error("a relation source without a table")),
            };
            sources.push(format!("{sql} AS {}", src.alias));
        }
        Ok(sources.join(", "))
    }

    // Resolve the source before rendering SQL. A column with a migration
    // default renders as IFNULL(...), so its SQL need not start with the alias.
    fn relation_source<'r>(
        &self,
        rel: &'r Rel,
        column: &RelationColumnRef,
    ) -> Result<&'r Src, Error> {
        let has = |src: &Src| match &src.table {
            Some(table) => self.schema.tables[table].has_column(&column.column),
            None => column.column == "id",
        };
        let src = match &column.scope {
            Some(scope) => rel
                .from
                .iter()
                .find(|src| &src.scope == scope)
                .or_else(|| rel.from.iter().find(|src| src.table.is_none() && has(src))),
            None => rel.from.iter().find(|src| has(src)),
        }
        .ok_or_else(|| query_error(format!("relation column {column:?} does not resolve")))?;
        if !has(src) {
            return Err(query_error(format!(
                "relation column {column:?} does not exist"
            )));
        }
        Ok(src)
    }

    fn resolve(&self, rel: &Rel, column: &RelationColumnRef) -> Result<String, Error> {
        let src = self.relation_source(rel, column)?;
        self.relation_sql(src, column)
    }

    fn relation_sql(&self, src: &Src, column: &RelationColumnRef) -> Result<String, Error> {
        Ok(match &src.table {
            Some(table) => column_sql(&self.schema.tables[table], &src.alias, &column.column)?,
            None if column.column == "id" => format!("{}.id", src.alias),
            None => format!("{}.{}", src.alias, quote(&column.column)),
        })
    }

    /// [`Self::resolve`] as an operand.
    fn resolve_term(&self, rel: &Rel, column: &RelationColumnRef) -> Result<Term, Error> {
        let src = self.relation_source(rel, column)?;
        let sql = self.relation_sql(src, column)?;
        Ok(match &src.table {
            Some(table) => self.large_term(&self.schema.tables[table], sql, &column.column),
            None => Term::Sql(sql),
        })
    }

    fn row_id(
        &self,
        rel: &Rel,
        row: RelationRowIdRef,
        scope: &RelScope<'_>,
    ) -> Result<String, Error> {
        Ok(match row {
            RelationRowIdRef::Current => rel
                .from
                .first()
                .map(|src| format!("{}.id", src.alias))
                .ok_or_else(|| query_error("current row id of an empty relation"))?,
            RelationRowIdRef::Outer => scope
                .outer
                .map(|(_, alias)| format!("{alias}.id"))
                .ok_or_else(|| query_error("outer row id outside a policy"))?,
            RelationRowIdRef::Frontier => scope
                .frontier
                .clone()
                .ok_or_else(|| query_error("frontier row id outside a gather step"))?,
        })
    }

    fn rel_value(
        &mut self,
        value: &RelationValueRef,
        rel: &Rel,
        scope: &RelScope<'_>,
    ) -> Result<Term, Error> {
        match value {
            RelationValueRef::Literal(json) => self.value_term(&json_value(json)?),
            RelationValueRef::Param(name) => {
                let value = self
                    .binding
                    .get(name)
                    .ok_or_else(|| query_error(format!("parameter `{name}` is not bound")))?
                    .clone();
                self.value_term(&value)
            }
            RelationValueRef::SessionRef(path) => {
                let value = scope.session.resolve(path);
                self.present(value)
            }
            RelationValueRef::OuterColumn(column) => {
                let (table, alias) = scope
                    .outer
                    .ok_or_else(|| query_error("outer column outside a policy"))?;
                self.pinned_term(table, alias, &column.column)
            }
            RelationValueRef::FrontierColumn(_) => Err(unsupported("frontier columns")),
            RelationValueRef::RowId(row) => Ok(Term::Sql(self.row_id(rel, *row, scope)?)),
        }
    }

    /// [`Self::rel_value`] compared with a value of type `ty`: a claim
    /// converts as [`claim_as`] says, as it does in a plain policy.
    fn rel_value_as(
        &mut self,
        value: &RelationValueRef,
        ty: Option<&ValueType>,
        rel: &Rel,
        scope: &RelScope<'_>,
    ) -> Result<Term, Error> {
        match value {
            RelationValueRef::SessionRef(path) if is_claim(path) => {
                self.claim_term(scope.session, path, ty)
            }
            // A bare string reads as the column's type, as the schema compile
            // reads it (`coerce_literal_for_column_type`): UUID-shaped text
            // compared with a text column stays text, and a UUID column's
            // literal is a UUID in any spelling. `json_value` alone decides by
            // shape, so a mismatch would never be equal and `!=` would admit
            // every row.
            RelationValueRef::Literal(serde_json::Value::String(text)) if ty.is_some() => {
                let value = match ty {
                    // Any spelling `Uuid::parse_str` reads (hyphenated,
                    // simple, braced, urn), as the compile accepts it.
                    Some(ValueType::Uuid) => uuid::Uuid::parse_str(text)
                        .map(Value::Uuid)
                        .unwrap_or_else(|_| Value::String(text.clone())),
                    _ => Value::String(text.clone()),
                };
                self.value_term(&value)
            }
            value => self.rel_value(value, rel, scope),
        }
    }

    /// The type of relation column `column` (nullability removed), when it
    /// resolves to a table's column.
    fn rel_column_type(&self, rel: &Rel, column: &RelationColumnRef) -> Option<ValueType> {
        let src = self.relation_source(rel, column).ok()?;
        self.schema.tables[src.table.as_ref()?]
            .column_type(&column.column)
            .map(|ty| unwrap_nullable_type(ty).clone())
    }

    fn rel_predicate(
        &mut self,
        predicate: &RelationPredicate,
        rel: &Rel,
        scope: &RelScope<'_>,
    ) -> Result<String, Error> {
        Ok(match predicate {
            RelationPredicate::True => "1".to_owned(),
            RelationPredicate::False => "0".to_owned(),
            RelationPredicate::And(parts) => {
                let parts = parts
                    .iter()
                    .map(|part| self.rel_predicate(part, rel, scope))
                    .collect::<Result<Vec<_>, _>>()?;
                and(&parts)
            }
            RelationPredicate::Or(parts) => {
                let parts = parts
                    .iter()
                    .map(|part| self.rel_predicate(part, rel, scope))
                    .collect::<Result<Vec<_>, _>>()?;
                or(&parts)
            }
            RelationPredicate::Not(part) => format!(
                "(NOT COALESCE({}, 0))",
                self.rel_predicate(part, rel, scope)?
            ),
            RelationPredicate::Cmp {
                left,
                op: RelationCmpOp::Eq,
                right,
            } if scope.key.is_some() && is_outer_id(right) => {
                // The correlation [`Self::exists_rel`] lifts out.
                let key = scope.key.expect("key");
                *key.borrow_mut() = Some(self.resolve(rel, left)?);
                "1".to_owned()
            }
            RelationPredicate::Cmp {
                left,
                op,
                right: RelationValueRef::SessionRef(path),
            } if crate::values::author_record(&left.column).is_some()
                && matches!(path.first().map(String::as_str), Some("user" | "identity")) =>
            {
                // An author record inside a relation compares as it does in a
                // plain policy.
                let schema = self.schema;
                let src = rel
                    .from
                    .iter()
                    .filter(|src| src.table.is_some())
                    .find(|src| left.scope.as_ref().is_none_or(|scope| &src.scope == scope))
                    .ok_or_else(|| {
                        query_error(format!("relation column {left:?} does not resolve"))
                    })?;
                let table = &schema.tables[src.table.as_ref().expect("a table source")];
                let alias = src.alias.clone();
                let op = match op {
                    RelationCmpOp::Eq => CmpOp::Eq,
                    RelationCmpOp::Ne => CmpOp::Ne,
                    RelationCmpOp::Lt => CmpOp::Lt,
                    RelationCmpOp::Le => CmpOp::Le,
                    RelationCmpOp::Gt => CmpOp::Gt,
                    RelationCmpOp::Ge => CmpOp::Ge,
                };
                self.author_cmp(table, &alias, &left.column, &op, path, scope.session)?
            }
            RelationPredicate::Cmp { left, op, right } => {
                let ty = self.rel_column_type(rel, left);
                let right = self.rel_value_as(right, ty.as_ref(), rel, scope)?;
                let left = self.resolve_term(rel, left)?;
                let op = match op {
                    RelationCmpOp::Eq => CmpOp::Eq,
                    RelationCmpOp::Ne => CmpOp::Ne,
                    RelationCmpOp::Lt => CmpOp::Lt,
                    RelationCmpOp::Le => CmpOp::Le,
                    RelationCmpOp::Gt => CmpOp::Gt,
                    RelationCmpOp::Ge => CmpOp::Ge,
                };
                self.cmp(op, left, right)?
            }
            RelationPredicate::IsNull { column } => {
                format!("({} IS NULL)", self.resolve(rel, column)?)
            }
            RelationPredicate::IsNotNull { column } => {
                format!("({} IS NOT NULL)", self.resolve(rel, column)?)
            }
            RelationPredicate::In { left, values } => {
                let ty = self.rel_column_type(rel, left);
                let left = self.resolve_term(rel, left)?;
                let options = values
                    .iter()
                    .map(|value| self.rel_value_as(value, ty.as_ref(), rel, scope))
                    .collect::<Result<Vec<_>, _>>()?;
                self.in_list(left, options)?
            }
            RelationPredicate::Contains { left, right } => {
                let ty = match self.rel_column_type(rel, left) {
                    Some(ValueType::Array(element)) => Some(*element),
                    Some(_) => Some(ValueType::String),
                    None => None,
                };
                let left = self.resolve_term(rel, left)?;
                let right =
                    self.unpinned(|ctx| ctx.rel_value_as(right, ty.as_ref(), rel, scope))?;
                self.contains(left, right)
            }
            RelationPredicate::StartsWith { left, right }
            | RelationPredicate::EndsWith { left, right } => {
                let end = matches!(predicate, RelationPredicate::EndsWith { .. });
                match self.rel_column_type(rel, left) {
                    Some(ValueType::String) | None => {}
                    Some(other) => {
                        return Err(query_error(format!(
                            "operand type mismatch: {} on {}, which has type {other:?}",
                            if end { "ends with" } else { "starts with" },
                            left.column
                        )));
                    }
                }
                let left = self.resolve_term(rel, left)?;
                let right = self.unpinned(|ctx| {
                    ctx.rel_value_as(right, Some(&ValueType::String), rel, scope)
                })?;
                self.affix(left, right, end)
            }
            RelationPredicate::Removed(removed) => match *removed {},
        })
    }
}

struct RelScope<'s> {
    outer: Option<(&'s Table, &'s str)>,
    frontier: Option<String>,
    session: &'s Session,
    /// Set when the relation's one outer reference is a conjoined
    /// `column = outer row id` ([`outer_key_only`]): that comparison
    /// compiles to true and leaves its column's SQL here.
    key: Option<&'s std::cell::RefCell<Option<String>>>,
}

impl Clone for RelScope<'_> {
    fn clone(&self) -> Self {
        Self {
            outer: self.outer,
            frontier: self.frontier.clone(),
            session: self.session,
            key: self.key,
        }
    }
}

/// Whether `query`'s root rows are picked by id (`id = x`, `id IN (..)`), as
/// a recheck of changed rows picks them.
fn narrowed_to_ids(query: &Query) -> bool {
    let is_id = |operand: &Operand| matches!(operand, Operand::Column(column) if column == "id");
    query.filters.iter().any(|filter| match filter {
        Predicate::Eq(left, right) => is_id(left) || is_id(right),
        Predicate::In(left, _) => is_id(left),
        _ => false,
    })
}

/// A value naming the outer row's id, which is never NULL.
fn is_outer_id(value: &RelationValueRef) -> bool {
    match value {
        RelationValueRef::RowId(RelationRowIdRef::Outer) => true,
        RelationValueRef::OuterColumn(column) => column.column == "id",
        _ => false,
    }
}

/// Whether `rel` refers to its outer row exactly once, as `column = outer
/// row id` in a conjunction of a filter outside any gather: then it holds
/// for an outer row exactly when that row's id is among the column's values
/// in the relation without the comparison.
fn outer_key_only(rel: &RelationExpr) -> bool {
    fn refs(value: &RelationValueRef) -> usize {
        matches!(
            value,
            RelationValueRef::OuterColumn(_) | RelationValueRef::RowId(RelationRowIdRef::Outer)
        ) as usize
    }
    fn key_refs(key: &RelationKeyRef) -> usize {
        matches!(key, RelationKeyRef::RowId(RelationRowIdRef::Outer)) as usize
    }
    fn predicate_refs(predicate: &RelationPredicate) -> usize {
        match predicate {
            RelationPredicate::Cmp { right, .. }
            | RelationPredicate::Contains { right, .. }
            | RelationPredicate::StartsWith { right, .. }
            | RelationPredicate::EndsWith { right, .. } => refs(right),
            RelationPredicate::In { values, .. } => values.iter().map(refs).sum(),
            RelationPredicate::Not(payload) => predicate_refs(payload),
            RelationPredicate::Removed(removed) => match *removed {},
            RelationPredicate::And(parts) | RelationPredicate::Or(parts) => {
                parts.iter().map(predicate_refs).sum()
            }
            RelationPredicate::IsNull { .. }
            | RelationPredicate::IsNotNull { .. }
            | RelationPredicate::True
            | RelationPredicate::False => 0,
        }
    }
    fn expr_refs(rel: &RelationExpr) -> usize {
        match rel {
            RelationExpr::TableScan { .. } => 0,
            RelationExpr::Filter { input, predicate } => {
                expr_refs(input) + predicate_refs(predicate)
            }
            RelationExpr::Join { left, right, .. } => expr_refs(left) + expr_refs(right),
            RelationExpr::Project { input, columns } => {
                expr_refs(input)
                    + columns
                        .iter()
                        .filter(|column| {
                            column.expr == RelationProjectExpr::RowId(RelationRowIdRef::Outer)
                        })
                        .count()
            }
            RelationExpr::Gather {
                seed,
                step,
                frontier_key,
                dedupe_key,
                ..
            } => {
                expr_refs(seed)
                    + expr_refs(step)
                    + key_refs(frontier_key)
                    + dedupe_key.iter().map(key_refs).sum::<usize>()
            }
            // Not compiled ([`Compiler::relation`] refuses them): count
            // them as correlated so nothing is lifted.
            _ => 2,
        }
    }
    /// A conjoined `column = outer row id` among `predicate`'s terms.
    fn keyed(predicate: &RelationPredicate) -> bool {
        match predicate {
            RelationPredicate::Cmp {
                op: RelationCmpOp::Eq,
                right,
                ..
            } => is_outer_id(right),
            RelationPredicate::And(parts) => parts.iter().any(keyed),
            _ => false,
        }
    }
    /// A filter keyed so, outside any gather.
    fn has_key(rel: &RelationExpr) -> bool {
        match rel {
            RelationExpr::Filter { input, predicate } => keyed(predicate) || has_key(input),
            RelationExpr::Join { left, right, .. } => has_key(left) || has_key(right),
            RelationExpr::Project { input, .. } => has_key(input),
            _ => false,
        }
    }
    expr_refs(rel) == 1 && has_key(rel)
}

struct Src {
    /// `None` until the columns read from `table` are known
    /// ([`Ctx::sources_sql`]).
    sql: Option<String>,
    alias: String,
    scope: String,
    /// `None` for a gather CTE, whose only column is `id`.
    table: Option<String>,
}

struct Rel {
    ctes: Vec<String>,
    from: Vec<Src>,
    wheres: Vec<String>,
    /// The projected `id`, when a projection named one.
    id: Option<String>,
}

impl Rel {
    fn output_id(&self) -> String {
        self.id
            .clone()
            .unwrap_or_else(|| format!("{}.id", self.from[0].alias))
    }
}

/// A projected cell: its name, its type and an enum column's tags.
pub type Projected = (String, ValueType, Option<crate::values::ColumnTags>);

fn projected(column: &crate::values::Column) -> Projected {
    (column.name.clone(), column.ty.clone(), column.tags.clone())
}

fn projection(table: &Table, select: Option<&[String]>) -> Result<Vec<Projected>, Error> {
    match select {
        None => Ok(table.columns.iter().map(projected).collect()),
        Some(select) => select
            .iter()
            .filter(|name| name.as_str() != "id")
            .map(|name| {
                table
                    .column(name)
                    .map(projected)
                    .ok_or_else(|| query_error(format!("unknown column `{}.{name}`", table.name)))
            })
            .collect(),
    }
}

/// One source of a flat join.
struct FlatSource<'a> {
    /// Its effective name: alias or table.
    name: String,
    /// The schema table it reads (a history source's table).
    base: &'a Table,
    /// What it reads as: the table, or a history source's versions.
    table: Table,
    alias: String,
    history: bool,
    /// Its SQL source; a history source's waits for its bound.
    sql: Option<String>,
}

/// The conjuncts of a filter: an `All` contributes each of its parts.
fn flatten_all<'p>(predicate: &'p Predicate, out: &mut Vec<&'p Predicate>) {
    match predicate {
        Predicate::All(parts) => parts.iter().for_each(|part| flatten_all(part, out)),
        predicate => out.push(predicate),
    }
}

/// The row id an array element names: array cells hold uuids as their
/// hyphenated text (see [`crate::values::to_sql`]).
fn array_element_id(element: &str) -> String {
    format!("unhex(replace({element}.value, '-', ''))")
}

/// What a value or column type is, for operand type checks: numbers of
/// any width compare with each other, a UUID with its string spelling.
#[derive(PartialEq, Debug)]
enum Kind {
    Number,
    Text,
    Bool,
    Uuid,
    Array,
    Bytes,
    Other,
}

fn type_kind(ty: &ValueType) -> Kind {
    match ty {
        ValueType::Nullable(inner) => type_kind(inner),
        ValueType::U8
        | ValueType::U16
        | ValueType::U32
        | ValueType::U64
        | ValueType::I32
        | ValueType::I64
        | ValueType::F64 => Kind::Number,
        ValueType::String => Kind::Text,
        ValueType::Bool => Kind::Bool,
        ValueType::Uuid => Kind::Uuid,
        ValueType::Array(_) => Kind::Array,
        ValueType::Bytes => Kind::Bytes,
        _ => Kind::Other,
    }
}

fn value_kind(value: &Value) -> Option<Kind> {
    Some(match value {
        Value::Nullable(None) => return None,
        Value::Nullable(Some(inner)) => return value_kind(inner),
        Value::U8(_)
        | Value::U16(_)
        | Value::U32(_)
        | Value::U64(_)
        | Value::U48(_)
        | Value::I32(_)
        | Value::I64(_)
        | Value::F64(_) => Kind::Number,
        Value::String(_) => Kind::Text,
        Value::Bool(_) => Kind::Bool,
        Value::Uuid(_) => Kind::Uuid,
        Value::Array(_) => Kind::Array,
        Value::Bytes(_) => Kind::Bytes,
        _ => Kind::Other,
    })
}

fn value_type_name(value: &Value) -> String {
    match value {
        Value::Nullable(Some(inner)) => value_type_name(inner),
        value => format!("{value:?}")
            .split(['(', ' ', '{'])
            .next()
            .unwrap_or_default()
            .to_owned(),
    }
}

/// An `in` literal must be a whole value of the column's type: a scalar
/// is no candidate for an array column (that is `contains`).
fn check_candidate(table: &Table, column: &str, option: &Operand) -> Result<(), Error> {
    let (Operand::Literal(value), Some(declared)) = (option, table.column(column)) else {
        return Ok(());
    };
    let (want, Some(got)) = (type_kind(&declared.ty), value_kind(value)) else {
        return Ok(());
    };
    let compatible = want == got
        || want == Kind::Other
        || got == Kind::Other
        || (want == Kind::Uuid && got == Kind::Text);
    if compatible {
        return Ok(());
    }
    Err(query_error(format!(
        "in candidate for column {column} has type {}, but the column has type {:?}",
        value_type_name(value),
        declared.ty
    )))
}

/// What a column's type supports beyond what compiling a query checks: a
/// JSON or bytes column takes no range comparison (`gt`, `gte`, `lt`,
/// `lte`) and can't order a query, and a JSON column takes no `contains`.
/// JSON is stored as text and bytes as a blob, so SQLite would compare
/// them as such, which means nothing for either. Bytes keep `contains` (a
/// byte subsequence, SPEC 19.5). Every other column type keeps what the
/// engine supports. Run at `prepare` only ([`Ctx::validate_prepared`]).
fn check_operators(
    table: &Table,
    filters: &[Predicate],
    order_by: &[crate::query::OrderBy],
) -> Result<(), Error> {
    check_operators_by(&|column| table.column(column), filters, order_by)
}

/// [`check_operators`], with `lookup` finding the column a name in the
/// query refers to (a flat join's names reach several tables).
fn check_operators_by<'t, 'o>(
    lookup: &dyn Fn(&str) -> Option<&'t crate::values::Column>,
    filters: &[Predicate],
    order_by: impl IntoIterator<Item = &'o crate::query::OrderBy>,
) -> Result<(), Error> {
    // `None`: the column supports everything; `Some(kind)`: it is one of
    // the restricted kinds.
    let restricted = |column: &str| {
        let declared = lookup(column)?;
        match type_kind(&declared.ty) {
            Kind::Bytes => Some("bytes"),
            Kind::Array => None,
            _ if declared.json => Some("JSON"),
            _ => None,
        }
    };
    fn walk(
        predicate: &Predicate,
        restricted: &dyn Fn(&str) -> Option<&'static str>,
    ) -> Result<(), Error> {
        let (op, left, right) = match predicate {
            Predicate::All(children) | Predicate::Any(children) => {
                return children
                    .iter()
                    .try_for_each(|child| walk(child, restricted));
            }
            Predicate::Not(child) => return walk(child, restricted),
            Predicate::Gt(l, r) => ("gt", l, r),
            Predicate::Gte(l, r) => ("gte", l, r),
            Predicate::Lt(l, r) => ("lt", l, r),
            Predicate::Lte(l, r) => ("lte", l, r),
            Predicate::Contains(l, r) => ("contains", l, r),
            _ => return Ok(()),
        };
        for operand in [left, right] {
            if let Operand::Column(column) = operand
                && let Some(kind) = restricted(column)
            {
                if kind == "bytes" && op == "contains" {
                    continue;
                }
                let supported = if kind == "bytes" {
                    "eq, ne, in, notIn, contains, isNull or isNotNull"
                } else {
                    "eq, ne, in, notIn, isNull or isNotNull"
                };
                return Err(query_error(format!(
                    "{kind} column \"{column}\" does not support \"{op}\"; use {supported}"
                )));
            }
        }
        Ok(())
    }
    for filter in filters {
        walk(filter, &restricted)?;
    }
    for key in order_by {
        if let Some(kind) = restricted(&key.column) {
            return Err(query_error(format!(
                "{kind} column \"{}\" cannot be used in orderBy",
                key.column
            )));
        }
    }
    Ok(())
}

/// `contains` searches text, bytes or an array.
/// A prefix or suffix test reads a text column only.
fn check_affix_text(table: &Table, column: &str) -> Result<(), Error> {
    let Some(declared) = table.column(column) else {
        return Ok(());
    };
    match type_kind(&declared.ty) {
        Kind::Text => Ok(()),
        _ => Err(query_error(format!(
            "operand type mismatch: starts/ends with on {column}, which has type {:?}",
            declared.ty
        ))),
    }
}

fn check_haystack(table: &Table, column: &str) -> Result<(), Error> {
    let Some(declared) = table.column(column) else {
        return Ok(());
    };
    match type_kind(&declared.ty) {
        Kind::Text | Kind::Bytes | Kind::Array | Kind::Other => Ok(()),
        _ => Err(query_error(format!(
            "operand type mismatch: contains on {column}, which has type {:?}",
            declared.ty
        ))),
    }
}

/// Whether `path` names a provider claim (`session.claims.*`), whose type
/// is known only from what it is compared with ([`claim_as`]).
pub(crate) fn is_claim(path: &[String]) -> bool {
    path.len() >= 2 && path[0] == "claims"
}

/// Whether two values are the same SQLite value (so `I32(5)` and `U64(5)`
/// are).
fn same_sql(a: &Value, b: &Value) -> bool {
    matches!((to_sql(a), to_sql(b)), (Ok(Some(a)), Ok(Some(b))) if a == b)
}

/// Whether an [`Operand::Claim`] key names a provider claim
/// (`session.claims.*`) rather than a part of the session itself.
fn is_provider_claim_key(key: &str) -> bool {
    key.starts_with('\0')
}

/// The type a policy literal compares a claim as.
fn literal_type(value: &Value) -> Option<ValueType> {
    Some(match value {
        Value::Uuid(_) => ValueType::Uuid,
        Value::String(_) => ValueType::String,
        Value::I32(_) | Value::I64(_) => ValueType::I64,
        // Timestamps and other unsigned values compare as they are.
        Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U48(_) | Value::U64(_) => {
            ValueType::U64
        }
        _ => return None,
    })
}

/// A stored table's own columns, then `stored`.
fn column_list(stored: &[&Column]) -> String {
    let mut columns = "rid, id, _branch, _clock, _writer, _state".to_owned();
    for column in stored {
        columns.push_str(&format!(", {}", quote(&column.stored)));
    }
    columns
}

/// The history arm of [`Ctx::cut_arms`] for a rule, `images` being the
/// `SELECT` of the images of rows changed since the cut at `seq`. A rule
/// reads its tables again for each row it judges, and the plain arm goes
/// through every changed row each time. Here SQLite makes the images once
/// and searches them by the rule's correlated keys; it makes none if nothing
/// changed. They hold only the columns the rule reads (`read`), and leave
/// out values of any length: those are read from history when a row is
/// reached, so the images stay small whatever the rows hold.
fn past_once(
    table: &Table,
    read: &[&Column],
    seq: &str,
    images: impl FnOnce(&str) -> String,
) -> String {
    let name = quote(&table.stored);
    // Not the name of a table the images are read from.
    let past = quote(&format!("{}__past", table.stored));
    let mut kept = "h.id, h._branch, h._clock, h._writer, h._state".to_owned();
    let mut arm =
        "CAST(NULL AS INTEGER), i.id, i._branch, i._clock, i._writer, i._state".to_owned();
    let mut long = false;
    for column in read {
        let stored = quote(&column.stored);
        if any_length(&column.ty) {
            long = true;
            arm.push_str(&format!(", l.{stored}"));
        } else {
            kept.push_str(&format!(", h.{stored}"));
            arm.push_str(&format!(", i.{stored}"));
        }
    }
    let values = if long {
        format!(
            " CROSS JOIN {} AS l ON l.id = i.id AND l._branch = i._branch \
             AND l._clock = i._clock AND l._writer = i._writer",
            quote(&format!("{}__h", table.stored))
        )
    } else {
        String::new()
    };
    format!(
        "SELECT * FROM (WITH {past} AS MATERIALIZED ({}) SELECT {arm} FROM {past} AS i{values}) \
         WHERE EXISTS (SELECT 1 FROM {name} WHERE _clock > {seq})",
        images(&kept)
    )
}

/// Whether a value of type `ty` can be of any length.
fn any_length(ty: &ValueType) -> bool {
    match ty {
        ValueType::Nullable(inner) => any_length(inner),
        ValueType::U8
        | ValueType::U16
        | ValueType::U32
        | ValueType::U48
        | ValueType::U64
        | ValueType::I32
        | ValueType::I64
        | ValueType::F64
        | ValueType::Bool
        | ValueType::Uuid
        | ValueType::EnumTag(_) => false,
        _ => true,
    }
}

/// Whether `column` is an array column (nullable or not).
/// A child row of `table` at `alias` correlates with `value` by `column`:
/// equal to it, or for an array column (a reverse array relation),
/// holding it.
fn correlate(table: &Table, alias: &str, column: &str, value: &str) -> Result<String, Error> {
    let sql = column_sql(table, alias, column)?;
    if is_array(table, column) {
        let e = format!("{alias}_e");
        return Ok(format!(
            "EXISTS (SELECT 1 FROM json_each({sql}) AS {e} WHERE {} = {value})",
            array_element_id(&e)
        ));
    }
    Ok(format!("{sql} = {value}"))
}

pub(crate) fn is_array(table: &Table, column: &str) -> bool {
    let Some(column) = table.column(column) else {
        return false;
    };
    let ty = match &column.ty {
        ValueType::Nullable(inner) => inner.as_ref(),
        ty => ty,
    };
    matches!(ty, ValueType::Array(_))
}

pub(crate) fn column_sql(table: &Table, alias: &str, column: &str) -> Result<String, Error> {
    if column == "id" {
        return Ok(format!("{alias}.id"));
    }
    if let Some((stored, whole)) = crate::values::author_record(column) {
        // A JSON array of the record's fields, read back by
        // `values::from_sql`.
        let identity = "json_array(issuer, subject)";
        let fields = if whole {
            format!("json_array(lower(hex(account)), {identity})")
        } else {
            identity.to_owned()
        };
        let code = match stored {
            "$deletedBy" => deletion_sql(table, alias, stored),
            _ => stored_sql(alias, stored),
        };
        return Ok(format!(
            "(SELECT {fields} FROM _jazz_authors WHERE n = {code})"
        ));
    }
    if let Some((stored, part)) = crate::values::author_part(column) {
        let code = match stored {
            "$deletedBy" => deletion_sql(table, alias, stored),
            _ => stored_sql(alias, stored),
        };
        return Ok(format!(
            "(SELECT {part} FROM _jazz_authors WHERE n = {code})"
        ));
    }
    if column == "$deletedAt" {
        return Ok(deletion_sql(table, alias, column));
    }
    if crate::values::elided_as(column).is_some() {
        return Ok(stored_sql(alias, column));
    }
    let Some(found) = table.column(column) else {
        return Err(query_error(format!(
            "unknown column `{}.{column}`",
            table.name
        )));
    };
    Ok(found.read_sql(format!("{alias}.{}", quote(table.stored_name(column)))))
}

/// The first deletion column a query's root selects, filters or orders by.
fn deletion_column(query: &Query) -> Option<String> {
    let mut found = query
        .select
        .iter()
        .flatten()
        .chain(query.order_by.iter().map(|order| &order.column))
        .find(|column| crate::values::is_deletion(column))
        .cloned();
    for filter in &query.filters {
        if found.is_some() {
            break;
        }
        filter.any_operand(&mut |operand| match operand {
            Operand::Column(column) if crate::values::is_deletion(column) => {
                found = Some(column.clone());
                true
            }
            _ => false,
        });
    }
    found
}

/// `$deletedAt` or the `$deletedBy` author code: the update stamp of a
/// deleted current version, which the deletion wrote, else NULL. A source
/// that carries them as columns (history versions, which take them from
/// their current row) is read directly.
fn deletion_sql(table: &Table, alias: &str, column: &str) -> String {
    if table.stored_provenance.iter().any(|c| c.stored == column) {
        return format!("{alias}.{}", quote(column));
    }
    let stamp = match column {
        "$deletedAt" => "$updatedAt",
        _ => "$updatedBy",
    };
    format!(
        "CASE WHEN ({alias}._state & {STATE_DELETED}) <> 0 THEN {} END",
        stored_sql(alias, stamp)
    )
}

/// A stored provenance column; an update stamp left NULL reads as the
/// create stamp it equals.
fn stored_sql(alias: &str, stored: &str) -> String {
    match crate::values::elided_as(stored) {
        Some(created) => format!(
            "COALESCE({alias}.{}, {alias}.{})",
            quote(stored),
            quote(created)
        ),
        None => format!("{alias}.{}", quote(stored)),
    }
}

fn and(parts: &[String]) -> String {
    if parts.is_empty() {
        "1".to_owned()
    } else {
        chain(parts, " AND ")
    }
}

pub(crate) fn or(parts: &[String]) -> String {
    if parts.is_empty() {
        "0".to_owned()
    } else {
        chain(parts, " OR ")
    }
}

/// Terms flatter than this join as one chain. SQLite parses a chain of n
/// terms n deep, and Durable Object SQLite caps expression depth at 100.
const CHAIN_MAX: usize = 32;

/// `EXISTS (SELECT 1 FROM {from} WHERE {conds})`, with any condition that
/// is itself such an `EXISTS` joined in: `EXISTS (A WHERE c AND EXISTS (B
/// WHERE d))` is `EXISTS (A, B WHERE c AND d)`. SQLite counts a nested
/// subquery's depth on top of its enclosing expressions', so an inheritance
/// chain nested level by level outgrows Durable Object SQLite's expression
/// depth cap of 100 within a few levels; joined, it stays one level deep.
fn semi_join(from: String, conds: Vec<String>) -> String {
    let mut sources = vec![from];
    let mut terms = Vec::with_capacity(conds.len());
    for cond in conds {
        match plain_exists(&cond) {
            Some((source, term)) => {
                sources.push(source.to_owned());
                terms.push(term.to_owned());
            }
            None => terms.push(cond),
        }
    }
    format!(
        "EXISTS (SELECT 1 FROM {} WHERE {})",
        sources.join(", "),
        and(&terms)
    )
}

/// The source list and condition of `sql` when it is exactly one
/// `EXISTS (SELECT 1 FROM {from} WHERE {cond})`, as [`semi_join`] writes.
fn plain_exists(sql: &str) -> Option<(&str, &str)> {
    const HEAD: &str = "EXISTS (SELECT 1 FROM ";
    let body = sql.strip_prefix(HEAD)?.strip_suffix(')')?;
    // Scan the body at nesting depth zero, outside quotes: it must not
    // close the EXISTS early, and its first top-level WHERE splits it.
    let bytes = body.as_bytes();
    let (mut depth, mut quote, mut split) = (0usize, None, None);
    for (i, &b) in bytes.iter().enumerate() {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None => match b {
                b'\'' | b'"' => quote = Some(b),
                b'(' => depth += 1,
                b')' if depth == 0 => return None,
                b')' => depth -= 1,
                b' ' if depth == 0 && split.is_none() && body[i..].starts_with(" WHERE ") => {
                    split = Some(i)
                }
                _ => {}
            },
        }
    }
    let split = split?;
    let (from, cond) = (&body[..split], &body[split + " WHERE ".len()..]);
    // Every source must be aliased: an unaliased one (`json_each(..)`)
    // names its columns bare, which another joined source could shadow.
    if !top_level(from)
        .split(',')
        .all(|source| source.contains(" AS "))
    {
        return None;
    }
    // Only a bare condition: no top-level clause after it.
    let top = top_level(cond);
    if [" GROUP BY ", " ORDER BY ", " LIMIT ", " HAVING "]
        .iter()
        .any(|clause| top.contains(clause))
    {
        return None;
    }
    Some((from, cond))
}

/// `sql` with every parenthesised or quoted span blanked out.
fn top_level(sql: &str) -> String {
    let (mut depth, mut quote) = (0usize, None);
    sql.bytes()
        .map(|b| {
            let keep = match quote {
                Some(q) => {
                    if b == q {
                        quote = None;
                    }
                    false
                }
                None => match b {
                    b'\'' | b'"' => {
                        quote = Some(b);
                        false
                    }
                    b'(' => {
                        depth += 1;
                        false
                    }
                    b')' => {
                        depth = depth.saturating_sub(1);
                        false
                    }
                    _ => depth == 0,
                },
            };
            if keep { b as char } else { ' ' }
        })
        .collect()
}

/// `parts` joined by `op`, nested in halves past [`CHAIN_MAX`] so the depth
/// grows with the log of the count. SQLite splits nested AND and OR terms
/// the same as a flat chain.
fn chain(parts: &[String], op: &str) -> String {
    if parts.len() <= CHAIN_MAX {
        return format!("({})", parts.join(op));
    }
    let (left, right) = parts.split_at(parts.len() / 2);
    format!("({}{op}{})", chain(left, op), chain(right, op))
}

/// Lists longer than this bind as one JSON array read by `json_each`, not
/// a parameter per value: Durable Object SQLite caps a statement at 100
/// bound parameters.
const BOUND_LIST_MAX: usize = 16;

/// Whether a relation's parent value is an array of references (possibly
/// nullable) rather than a scalar: the two compile to different SQL.
pub(crate) fn is_ref_array(parent: &Value) -> bool {
    match parent {
        Value::Nullable(Some(inner)) => matches!(**inner, Value::Array(_)),
        value => matches!(value, Value::Array(_)),
    }
}

/// A `SELECT` of `values` from the JSON array bound at `mark`, and that
/// array; `None` when the values have no exact shared JSON form (reals, or
/// blobs mixed with other types).
pub(crate) fn json_list(values: &[&Sql], mark: &str) -> Option<(String, Sql)> {
    let blobs = values.iter().any(|value| matches!(value, Sql::Blob(_)));
    let mut items = Vec::with_capacity(values.len());
    for value in values {
        items.push(match value {
            Sql::Null => serde_json::Value::Null,
            Sql::Blob(bytes) => serde_json::Value::String(hex(bytes)),
            _ if blobs => return None,
            Sql::Integer(n) => serde_json::Value::from(*n),
            Sql::Text(text) => serde_json::Value::String(String::from_utf8(text.clone()).ok()?),
            Sql::Real(_) => return None,
        });
    }
    let column = if blobs { "unhex(value)" } else { "value" };
    Some((
        format!("SELECT {column} FROM json_each({mark})"),
        Sql::Text(serde_json::Value::Array(items).to_string().into_bytes()),
    ))
}

/// Ids as a JSON array for [`json_list`]'s blob form.
pub(crate) fn json_ids<'a>(ids: impl IntoIterator<Item = &'a [u8]>) -> Sql {
    let items: Vec<serde_json::Value> = ids
        .into_iter()
        .map(|id| serde_json::Value::String(hex(id)))
        .collect();
    Sql::Text(serde_json::Value::Array(items).to_string().into_bytes())
}

/// The versions a cut names one by one ([`Cut::extra`]), as two JSON arrays
/// `json_each` reads: however many there are, a statement binds two
/// parameters and its text stays the same.
pub(crate) struct NamedVersions {
    /// The positions of those known by position alone.
    pub(crate) accepted: Sql,
    /// The position and writer (hex) of each pending one.
    pub(crate) pending: Sql,
}

impl NamedVersions {
    pub(crate) fn of(versions: &[Rank]) -> Self {
        let (mut accepted, mut pending) = (Vec::new(), Vec::new());
        for (at, writer) in versions {
            match writer.filter(|_| !at.accepted()) {
                None => accepted.push(serde_json::json!(at.t())),
                Some((node, tx)) => pending.push(serde_json::json!([
                    at.t(),
                    hex(&crate::db::sync::writer_bytes(node, tx))
                ])),
            }
        }
        let list = |items: Vec<serde_json::Value>| {
            Sql::Text(serde_json::Value::Array(items).to_string().into_bytes())
        };
        Self {
            accepted: list(accepted),
            pending: list(pending),
        }
    }

    /// Whether the version at `alias` (its prefix, `c.` or empty) is one of
    /// those bound at `accepted` and `pending`.
    pub(crate) fn condition(alias: &str, accepted: &str, pending: &str) -> String {
        format!(
            "({alias}_clock IN (SELECT value FROM json_each({accepted})) \
             OR ({alias}_clock, {alias}_writer) IN (SELECT json_extract(value, '$[0]'), \
             unhex(json_extract(value, '$[1]')) FROM json_each({pending})))"
        )
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(DIGITS[(byte >> 4) as usize] as char);
        out.push(DIGITS[(byte & 15) as usize] as char);
    }
    out
}

fn bool_sql(value: bool) -> String {
    if value { "1" } else { "0" }.to_owned()
}

/// Jazz comparison semantics: equality treats null as a value (null = null),
/// orderings are false against null, and everything is false against NaN.
/// Orderings and `IN` stay bare so SQLite can use an index for them: their
/// SQL null means false, which AND, OR and WHERE already treat as false;
/// only NOT (and a condition read as a value) coalesces it.
fn is_range(op: &CmpOp) -> bool {
    matches!(op, CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge)
}

/// `$createdBy.account` equal to a bound (non-null) account, as the
/// creator codes interned for that account and then the rows that carry one
/// of them. With an index on the stored code, a read seeks: it costs the
/// rows it matches, not the rows the table holds. An account has one code
/// per login identity; `IN` takes them all.
///
/// `+n` drops the key's integer affinity, which would otherwise stop SQLite
/// using the index on the untyped stored column. The `IS NOT NULL` guard
/// keeps the result true or false, as the `IS` comparison it replaces is,
/// so `NOT` and `OR` around it read the same.
fn creator_seek(code: &str, account: &str) -> String {
    format!(
        "({code} IS NOT NULL AND {code} IN (SELECT +n FROM _jazz_authors WHERE account = {account}))"
    )
}

fn cmp_plain(op: &CmpOp, l: &str, r: &str) -> String {
    match op {
        CmpOp::Eq => format!("({l} IS {r})"),
        CmpOp::Ne => format!("({l} IS NOT {r})"),
        CmpOp::Lt => format!("({l} < {r})"),
        CmpOp::Le => format!("({l} <= {r})"),
        CmpOp::Gt => format!("({l} > {r})"),
        CmpOp::Ge => format!("({l} >= {r})"),
    }
}

/// A large-capable cell `c` against any other SQL term `r`. Equality is by
/// cell: a chunked cell is an INTEGER no inline value equals. A chunked cell
/// takes part in no range, so ranges match inline cells only (SPEC 19.5).
fn large_against(op: &CmpOp, c: &str, r: &str) -> String {
    match op {
        CmpOp::Eq => format!("({c} IS {r})"),
        CmpOp::Ne => format!("(NOT ({c} IS {r}))"),
        op => format!(
            "(NOT {} AND {})",
            crate::large::chunked_sql(c),
            cmp_plain(op, c, r)
        ),
    }
}

/// `a op b` as `b flip(op) a`.
fn flip(op: &CmpOp) -> CmpOp {
    match op {
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::Le => CmpOp::Ge,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::Ge => CmpOp::Le,
        op => op.clone(),
    }
}

/// Comparing a large-capable column with a literal over the inline
/// threshold: the literal could only equal a chunked value, which compares
/// by identity (SPEC 19.5).
fn long_literal(column: &LargeColumn) -> Error {
    unsupported(format!(
        "comparing `{}.{}` with a literal over {} bytes",
        column.table, column.column, column.inline_max
    ))
}

/// The logical bytes of a bound string or bytes literal.
fn literal_of(value: &Sql) -> Option<&[u8]> {
    match value {
        Sql::Text(bytes) | Sql::Blob(bytes) => Some(bytes),
        _ => None,
    }
}

impl Ctx<'_> {
    /// [`Self::column_term`] for a comparison in the root read policy:
    /// a pinned column of the root row reads as its filter's placeholder
    /// (see `root_rows`). Kept a plain SQL term, so the comparison is
    /// compiled exactly as it is against the column; only its text
    /// changes. Only comparison sites call this, never a function over
    /// the column.
    fn pinned_term(&self, table: &Table, alias: &str, column: &str) -> Result<Term, Error> {
        let term = self.column_term(table, alias, column)?;
        if !self.pinning {
            return Ok(term);
        }
        if let Term::Sql(sql) = &term
            && let Some((_, placeholder)) = self.pins.iter().find(|(pinned, _)| pinned == sql)
        {
            return Ok(Term::Sql(placeholder.clone()));
        }
        Ok(term)
    }

    /// `body` with no pin in force: for operands that are a function's
    /// arguments, where equal values need not be interchangeable.
    fn unpinned<T>(&mut self, body: impl FnOnce(&mut Self) -> T) -> T {
        let pinning = std::mem::replace(&mut self.pinning, false);
        let result = body(self);
        self.pinning = pinning;
        result
    }

    /// A column as an operand: a large-capable column compares by its cell.
    fn column_term(&self, table: &Table, alias: &str, column: &str) -> Result<Term, Error> {
        let sql = column_sql(table, alias, column)?;
        if column == "$createdBy.account" {
            return Ok(Term::Creator {
                cell: sql,
                code: stored_sql(alias, "$createdBy"),
            });
        }
        Ok(self.large_term(table, sql, column))
    }

    fn large_term(&self, table: &Table, sql: String, column: &str) -> Term {
        if let Some(col) = table.column(column)
            && let Some(tags) = col.tags.clone()
        {
            return Term::Enum(EnumColumn {
                cell: sql,
                tags,
                column: col.clone(),
            });
        }
        match table.column(column) {
            Some(col)
                if column != "id"
                    && crate::values::elided_as(column).is_none()
                    && crate::values::author_part(column).is_none()
                    && crate::values::author_record(column).is_none()
                    && crate::large::large_capable(col) =>
            {
                Term::Large(LargeColumn {
                    cell: sql,
                    table: table.stored.clone(),
                    column: col.stored.clone(),
                    inline_max: crate::large::inline_max(col),
                })
            }
            _ => Term::Sql(sql),
        }
    }

    /// An author record (`$createdBy`, `$updatedBy.identity`, ...) against
    /// `session.user` (compared by account) or `session.identity` (compared
    /// by issuer and subject). An accountless session matches no whole
    /// author record, so it is never mistaken for the system account
    /// [`crate::values::author_key`] stores it under.
    fn author_cmp(
        &mut self,
        table: &Table,
        alias: &str,
        column: &str,
        op: &CmpOp,
        path: &[String],
        session: &Session,
    ) -> Result<String, Error> {
        let (_, whole) = crate::values::author_record(column).expect("author record");
        let path: Vec<&str> = path.iter().map(String::as_str).collect();
        // An author record matches `session.user` by account alone, so
        // every identity linked to the account matches; its identity matches
        // `session.identity`, the exact login.
        let parts: &[&str] = match (whole, path.as_slice()) {
            (true, ["user"]) => &["account"],
            (false, ["identity"]) => &["issuer", "subject"],
            _ => {
                let record = column.trim_end_matches(".identity");
                return Err(query_error(format!(
                    "comparing `{column}` with `session.{}`: compare `{record}` with \
                     `session.user` (the account) or `{record}.identity` with \
                     `session.identity` (the exact login)",
                    path.join(".")
                )));
            }
        };
        let negate = match op {
            CmpOp::Eq => false,
            CmpOp::Ne => true,
            op => {
                return Err(unsupported(format!(
                    "comparing the author record `{column}` with {op:?}"
                )));
            }
        };
        // An accountless session authored no row, and matching it as the
        // system account would hand it every system-written row once only
        // accounts are compared: it matches no author record.
        if session.system || session.subject.is_none() || (whole && session.account.is_none()) {
            return Ok(bool_sql(negate));
        }
        let record = if whole {
            column.to_owned()
        } else {
            column.trim_end_matches(".identity").to_owned()
        };
        let mut clauses = Vec::new();
        for part in parts {
            let field = match *part {
                "account" => format!("{record}.account"),
                part => format!("{record}.identity.{part}"),
            };
            let left = self.column_term(table, alias, &field)?;
            let value = match *part {
                "account" => session.account.map(Value::Uuid),
                part => session.resolve(&["identity".into(), part.into()]),
            };
            let right = self.present(value)?;
            clauses.push(self.cmp(CmpOp::Eq, left, right)?);
        }
        let all = and(&clauses);
        Ok(if negate {
            format!("(NOT COALESCE({all}, 0))")
        } else {
            all
        })
    }

    /// A bound value an enum column's rank is compared with: a variant name
    /// with a tag here, rebound as its rank (see [`EnumColumn::ordered`]).
    fn ranked(&mut self, column: &EnumColumn, term: Term) -> Term {
        let Term::Bound(placeholder, Sql::Text(name)) = &term else {
            return term;
        };
        let rank = std::str::from_utf8(name)
            .ok()
            .and_then(|name| column.column.rank(name));
        let Some(rank) = rank else {
            return term;
        };
        let slot = placeholder[1..]
            .parse::<usize>()
            .expect("a numbered placeholder")
            - 1;
        self.params[slot] = Sql::Integer(rank);
        Term::Bound(placeholder.clone(), Sql::Integer(rank))
    }

    /// A bound value an enum column is compared with: a variant name with a
    /// tag here, rebound as the tag.
    fn tagged(&mut self, column: &EnumColumn, term: Term) -> Term {
        let Term::Bound(placeholder, Sql::Text(name)) = &term else {
            return term;
        };
        let tag = std::str::from_utf8(name)
            .ok()
            .and_then(|name| column.tags.borrow().tag(name));
        let Some(tag) = tag else {
            return term;
        };
        let slot = placeholder[1..]
            .parse::<usize>()
            .expect("a numbered placeholder")
            - 1;
        self.params[slot] = Sql::Integer(tag);
        Term::Bound(placeholder.clone(), Sql::Integer(tag))
    }

    fn cmp(&mut self, op: CmpOp, left: Term, right: Term) -> Result<String, Error> {
        // A range needs the literal's place in the order: a name the
        // column never held has none.
        if is_range(&op) {
            for (column, other) in [(&left, &right), (&right, &left)] {
                if let (Term::Enum(column), Term::Bound(_, Sql::Text(name))) = (column, other) {
                    let name = String::from_utf8_lossy(name);
                    if column.tags.borrow().tag(&name).is_none() {
                        return Err(query_error(format!(
                            "comparing `{}` with `{name}`, which is not one of its variants",
                            column.column.name
                        )));
                    }
                }
            }
        }
        Ok(match (left, right) {
            (Term::Missing | Term::NaN, _) | (_, Term::Missing | Term::NaN) => "0".to_owned(),
            (Term::Creator { code, .. }, Term::Bound(value, sql))
            | (Term::Bound(value, sql), Term::Creator { code, .. })
                if op == CmpOp::Eq && !matches!(sql, Sql::Null) =>
            {
                creator_seek(&code, &value)
            }
            // A range in a schema whose order is not tag order compares
            // ranks.
            (Term::Enum(column), right @ Term::Bound(..))
                if is_range(&op) && column.ordered().is_some() =>
            {
                let right = self.ranked(&column, right);
                let left = column.ordered().expect("checked");
                cmp_plain(&op, &left, right.sql().expect("present"))
            }
            (left @ Term::Bound(..), Term::Enum(column))
                if is_range(&op) && column.ordered().is_some() =>
            {
                let left = self.ranked(&column, left);
                let right = column.ordered().expect("checked");
                cmp_plain(&op, left.sql().expect("present"), &right)
            }
            (Term::Enum(column), right @ Term::Bound(..)) => {
                let right = self.tagged(&column, right);
                cmp_plain(&op, &column.cell, right.sql().expect("present"))
            }
            (left @ Term::Bound(..), Term::Enum(column)) => {
                let left = self.tagged(&column, left);
                cmp_plain(&op, left.sql().expect("present"), &column.cell)
            }
            (Term::Enum(a), Term::Enum(b)) if std::rc::Rc::ptr_eq(&a.tags, &b.tags) => {
                match (is_range(&op), a.ordered(), b.ordered()) {
                    (true, Some(l), Some(r)) => cmp_plain(&op, &l, &r),
                    _ => cmp_plain(&op, &a.cell, &b.cell),
                }
            }
            // Two enum columns' tags differ: they compare by name, as
            // anything else does with one.
            (Term::Enum(column), other) => return self.cmp(op, column.names(), other),
            (other, Term::Enum(column)) => return self.cmp(op, other, column.names()),
            (Term::Large(column), Term::Bound(sql, value)) => {
                self.cmp_large(&op, &column, &sql, &value)?
            }
            (Term::Bound(sql, value), Term::Large(column)) => {
                self.cmp_large(&flip(&op), &column, &sql, &value)?
            }
            (Term::Large(a), Term::Large(b)) => self.cmp_large_pair(&op, &a, &b)?,
            (Term::Large(column), other) => {
                large_against(&op, &column.cell, other.sql().expect("present"))
            }
            (other, Term::Large(column)) => {
                large_against(&flip(&op), &column.cell, other.sql().expect("present"))
            }
            (left, right) => cmp_plain(
                &op,
                left.sql().expect("present"),
                right.sql().expect("present"),
            ),
        })
    }

    /// A large-capable cell against a bound value. Every value up to the
    /// inline threshold has one inline cell, which compares as SQLite
    /// compares the value; a chunked cell equals no such literal and takes
    /// part in no range (SPEC 19.5).
    fn cmp_large(
        &mut self,
        op: &CmpOp,
        column: &LargeColumn,
        p: &str,
        value: &Sql,
    ) -> Result<String, Error> {
        let c = &column.cell;
        if literal_of(value).is_some_and(|literal| literal.len() > column.inline_max)
            && matches!(op, CmpOp::Eq | CmpOp::Ne)
        {
            return Err(long_literal(column));
        }
        Ok(large_against(op, c, p))
    }

    /// Two large-capable cells: equal when both are inline and equal, or
    /// both name the same chunked cell (SPEC 19.5).
    fn cmp_large_pair(
        &mut self,
        op: &CmpOp,
        a: &LargeColumn,
        b: &LargeColumn,
    ) -> Result<String, Error> {
        let eq = format!("({} IS {})", a.cell, b.cell);
        match op {
            CmpOp::Eq => Ok(eq),
            CmpOp::Ne => Ok(format!("(NOT {eq})")),
            _ => Err(unsupported(format!(
                "ordering comparisons between two string or bytes columns (`{}.{}`, `{}.{}`)",
                a.table, a.column, b.table, b.column
            ))),
        }
    }

    fn in_list(&mut self, left: Term, options: Vec<Term>) -> Result<String, Error> {
        let options: Vec<Term> = options
            .into_iter()
            .filter(|option| !matches!(option, Term::Missing | Term::NaN))
            .collect();
        if options.is_empty() || matches!(left, Term::Missing | Term::NaN) {
            return Ok("0".to_owned());
        }
        // An enum column in a list of names: in their tags, else by name.
        let (left, options) = match left {
            Term::Enum(column) if options.iter().all(|o| matches!(o, Term::Bound(..))) => {
                let options = options
                    .into_iter()
                    .map(|option| self.tagged(&column, option))
                    .collect();
                (Term::Enum(column), options)
            }
            Term::Enum(column) => (column.names(), options),
            left => (left, options),
        };
        let options: Vec<Term> = options
            .into_iter()
            .map(|option| match option {
                Term::Enum(column) => column.names(),
                option => option,
            })
            .collect();
        if let Term::Large(column) = &left {
            // A chunked cell is in no list of inline values; a longer
            // literal is refused as `=` refuses it.
            let long = |option: &Term| match option {
                Term::Bound(_, value) => {
                    literal_of(value).is_some_and(|literal| literal.len() > column.inline_max)
                }
                _ => false,
            };
            if options.iter().any(long) {
                return Err(long_literal(column));
            }
        }
        let list = self.bound_list(&options);
        let list = list.unwrap_or_else(|| {
            let list: Vec<&str> = options.iter().filter_map(Term::sql).collect();
            list.join(", ")
        });
        Ok(format!("({} IN ({list}))", left.sql().expect("present")))
    }

    /// A long list of values bound last, rebound as one JSON array
    /// ([`json_list`]): its `SELECT`, or `None` to keep one placeholder per
    /// value.
    fn bound_list(&mut self, options: &[Term]) -> Option<String> {
        if options.len() <= BOUND_LIST_MAX || options.len() > self.params.len() {
            return None;
        }
        let first = self.params.len() - options.len();
        let mut values = Vec::with_capacity(options.len());
        for (i, option) in options.iter().enumerate() {
            match option {
                Term::Bound(mark, value) if *mark == format!("?{}", first + i + 1) => {
                    values.push(value)
                }
                _ => return None,
            }
        }
        let (select, array) = json_list(&values, &format!("?{}", first + 1))?;
        self.params.truncate(first);
        self.params.push(array);
        Some(select)
    }

    /// An array cell (JSON text, see [`crate::values::to_sql`]) holding an
    /// element equal to `right`.
    fn array_contains(&mut self, left: Term, right: Term) -> String {
        // An enum array holds its variants' tags.
        let right = match &left {
            Term::Enum(column) => match self.tagged(column, right) {
                Term::Bound(placeholder, Sql::Integer(_)) => {
                    let array = left.sql().expect("present");
                    return format!(
                        "EXISTS (SELECT 1 FROM json_each({array}) WHERE value = {placeholder})"
                    );
                }
                right => right,
            },
            _ => right,
        };
        let (Some(array), Term::Bound(placeholder, needle)) = (left.sql(), right) else {
            return "0".to_owned();
        };
        // Rebind the needle in its own slot, as `json_each` reads elements.
        let slot = placeholder[1..]
            .parse::<usize>()
            .expect("a numbered placeholder")
            - 1;
        self.params[slot] = crate::values::array_needle(needle);
        let needle = placeholder;
        format!("EXISTS (SELECT 1 FROM json_each({array}) WHERE value = {needle})")
    }

    /// Text `left` starting (`end` false) or ending (`end` true) with text
    /// `right`, bytewise on UTF-8. NULL on either side is false. Like
    /// [`Self::contains`], a chunked cell is an INTEGER, not its value, and
    /// matches nothing (SPEC 19.5).
    fn affix(&mut self, left: Term, right: Term, end: bool) -> String {
        let chunked = |term: &Term, sql: &str| {
            matches!(term, Term::Large(_))
                .then(|| format!("NOT {}", crate::large::chunked_sql(sql)))
        };
        let (Some(l), Some(r)) = (left.sql(), right.sql()) else {
            return "0".to_owned();
        };
        let (lb, rb) = (format!("CAST({l} AS BLOB)"), format!("CAST({r} AS BLOB)"));
        // `substr` and `length` count bytes on a BLOB. `substr` of an empty
        // BLOB is NULL, so the empty needle is matched by length; NULL on
        // either side leaves the test NULL, read as false.
        let test = if end {
            format!(
                "({lb} IS NOT NULL AND (length({rb}) = 0 OR (length({lb}) >= length({rb}) \
                 AND substr({lb}, length({lb}) - length({rb}) + 1) = {rb})))"
            )
        } else {
            format!(
                "({lb} IS NOT NULL AND (length({rb}) = 0 \
                 OR substr({lb}, 1, length({rb})) = {rb}))"
            )
        };
        let mut parts: Vec<String> = [chunked(&left, l), chunked(&right, r)]
            .into_iter()
            .flatten()
            .collect();
        parts.push(format!("COALESCE({test}, 0)"));
        if parts.len() == 1 {
            return parts.pop().expect("one part");
        }
        format!("({})", parts.join(" AND "))
    }

    fn contains(&mut self, left: Term, right: Term) -> String {
        // Text containment reads an enum cell as its name.
        let names = |term: Term| match term {
            Term::Enum(column) => column.names(),
            term => term,
        };
        let (left, right) = (names(left), names(right));
        let (Some(l), Some(r)) = (left.sql(), right.sql()) else {
            return "0".to_owned();
        };
        // Bytewise: TEXT `instr` steps by code point.
        let instr = |l: &str, r: &str| {
            format!("COALESCE(instr(CAST({l} AS BLOB), CAST({r} AS BLOB)) > 0, 0)")
        };
        // A chunked cell is an INTEGER, not its value: it contains nothing and
        // is contained in nothing (SPEC 19.5).
        let mut guards = Vec::new();
        if matches!(left, Term::Large(_)) {
            guards.push(format!("NOT {}", crate::large::chunked_sql(l)));
        }
        if matches!(right, Term::Large(_)) {
            guards.push(format!("NOT {}", crate::large::chunked_sql(r)));
        }
        if guards.is_empty() {
            return instr(l, r);
        }
        format!("({} AND {})", guards.join(" AND "), instr(l, r))
    }
}

/// Whether a filter `column IS literal` may pin `column` for the root's
/// read policy: a number, bool or uuid cell compared as it is, so a value
/// equal to it under `IS` stands in for it in every comparison. Not an
/// enum, an array or JSON, an elided or author column, and not text or
/// bytes: those are large-capable, and a large cell compares by its own
/// rules (`cmp_large`), which a pin would bypass.
fn pinnable(table: &Table, column: &str) -> bool {
    let Some(col) = table.column(column) else {
        return column == "id";
    };
    col.tags.is_none()
        && crate::values::elided_as(column).is_none()
        && crate::values::author_part(column).is_none()
        && crate::values::author_record(column).is_none()
        && !crate::large::large_capable(col)
        && matches!(
            table.column_type(column).map(unwrap_nullable_type),
            Some(
                ValueType::U8
                    | ValueType::U16
                    | ValueType::U32
                    | ValueType::U64
                    | ValueType::I32
                    | ValueType::I64
                    | ValueType::F64
                    | ValueType::Bool
                    | ValueType::Uuid
            )
        )
}

#[derive(Clone, Copy)]
pub(crate) enum OrderKey<'q> {
    Column(&'q str),
    Clock,
    Branch,
}

struct OrderTerm<'q> {
    key: OrderKey<'q>,
    sql: String,
    direction: OrderDirection,
}

impl OrderTerm<'_> {
    fn sql_direction(&self) -> &'static str {
        match self.direction {
            OrderDirection::Asc => "ASC",
            OrderDirection::Desc => "DESC",
        }
    }
}

enum RowSource {
    Current,
    History,
}

fn explicit_order(order: &[OrderBy]) -> impl Iterator<Item = (OrderKey<'_>, OrderDirection)> {
    order
        .iter()
        .map(|key| (OrderKey::Column(key.column.as_str()), key.direction))
}

/// Keep the first explicit ID.
/// All implicit keys follow the last requested direction (ascending by default).
fn row_order<'q>(
    table: &Table,
    order: &'q [OrderBy],
    source: RowSource,
) -> Vec<(OrderKey<'q>, OrderDirection)> {
    let direction = order
        .last()
        .map_or(OrderDirection::Asc, |key| key.direction);
    let mut keys = Vec::new();
    let mut has_id = false;
    for (key, direction) in explicit_order(order) {
        if matches!(key, OrderKey::Column("id")) {
            if has_id {
                continue;
            }
            has_id = true;
        }
        keys.push((key, direction));
    }
    if !has_id {
        keys.push((OrderKey::Column("id"), direction));
    }
    if matches!(source, RowSource::History) {
        keys.push((OrderKey::Clock, direction));
    }
    if !table.branch_by.is_empty() {
        keys.push((OrderKey::Branch, direction));
    }
    keys
}

fn row_order_terms<'q>(
    table: &Table,
    alias: &str,
    order: &'q [OrderBy],
    source: RowSource,
) -> Result<Vec<OrderTerm<'q>>, Error> {
    sql_order_terms(table, alias, row_order(table, order, source))
}

fn sql_order_terms<'q>(
    table: &Table,
    alias: &str,
    keys: impl IntoIterator<Item = (OrderKey<'q>, OrderDirection)>,
) -> Result<Vec<OrderTerm<'q>>, Error> {
    keys.into_iter()
        .map(|(key, direction)| {
            let sql = match key {
                OrderKey::Column(column) => {
                    if crate::values::author_record(column).is_some() {
                        return Err(unsupported(format!(
                            "ordering by the author record `{column}` (order by its parts)"
                        )));
                    }
                    let sql = column_sql(table, alias, column)?;
                    // Enums sort in schema declaration order.
                    table
                        .column(column)
                        .and_then(|c| c.rank_sql(&sql))
                        .unwrap_or(sql)
                }
                OrderKey::Clock => format!("{alias}._clock"),
                OrderKey::Branch => format!("{alias}._branch"),
            };
            Ok(OrderTerm {
                key,
                sql,
                direction,
            })
        })
        .collect()
}

fn order_clause(terms: &[OrderTerm<'_>]) -> String {
    terms
        .iter()
        .map(|term| format!("{} {}", term.sql, term.sql_direction()))
        .collect::<Vec<_>>()
        .join(", ")
}

fn is_id(operand: &Operand) -> bool {
    matches!(operand, Operand::Column(column) if column == "id")
}

/// A row-id predicate on an unbranched table, with the branch key every
/// such row has (`''`): together they are the whole `UNIQUE (id, _branch)` key,
/// so SQLite seeks the ids instead of preferring a declared index that
/// also covers the order or another filter.
fn whole_key(table: &Table, alias: &str, sql: String) -> String {
    if table.branch_by.is_empty() {
        format!("({sql} AND {alias}._branch = X'')")
    } else {
        sql
    }
}

/// A public schema value (policy literals, defaults) as a storage value.
fn public_value(value: &crate::tools::Value) -> Result<Value, Error> {
    use crate::tools::Value as P;
    Ok(match value {
        P::Integer(v) => Value::I32(*v),
        P::BigInt(v) => Value::I64(*v),
        P::Double(v) => Value::F64(*v),
        P::Boolean(v) => Value::Bool(*v),
        P::Text(v) => Value::String(v.clone()),
        P::Timestamp(v) => Value::U64(*v),
        P::Uuid(v) => Value::Uuid(*v.uuid()),
        P::Bytea(v) => Value::Bytes(v.clone()),
        P::Null => Value::Nullable(None),
        other => return Err(unsupported(format!("policy literal {other:?}"))),
    })
}

/// A relation-IR literal: a bare JSON value or a typed public-value envelope.
fn json_value(json: &serde_json::Value) -> Result<Value, Error> {
    use serde_json::Value as J;
    if let Ok(value) = serde_json::from_value::<crate::tools::Value>(json.clone()) {
        return public_value(&value);
    }
    Ok(match json {
        J::Null => Value::Nullable(None),
        J::Bool(v) => Value::Bool(*v),
        J::Number(n) if n.is_i64() => Value::I64(n.as_i64().unwrap_or_default()),
        J::Number(n) => Value::F64(n.as_f64().unwrap_or(f64::NAN)),
        J::String(s) => match uuid::Uuid::parse_str(s) {
            Ok(uuid) if s.len() == 36 => Value::Uuid(uuid),
            _ => Value::String(s.clone()),
        },
        other => return Err(unsupported(format!("relation literal {other}"))),
    })
}

/// `target`'s `operation` policy split as a parent chain: when `table`
/// inherits from its own rows through the scalar reference `via` and that
/// policy is `base OR (guards AND INHERITS(operation, via))`, the other
/// disjuncts, the guards a row meets to take the hop, and the hop's own
/// depth bound. None when any of them inherits further: that case unrolls
/// level by level.
fn recursive_base<'p>(
    table: &Table,
    target: &'p Table,
    operation: Operation,
    via: &str,
) -> Option<ParentChain<'p>> {
    let array = |ty: &ValueType| match ty {
        ValueType::Nullable(inner) => matches!(**inner, ValueType::Array(_)),
        ty => matches!(ty, ValueType::Array(_)),
    };
    if target.stored != table.stored || target.column(via).is_none_or(|c| array(&c.ty)) {
        return None;
    }
    let PolicyExpr::Or(parts) = target.policy(operation)? else {
        return None;
    };
    let is_hop = |part: &PolicyExpr| {
        matches!(part, PolicyExpr::Inherits { operation: op, via_column, .. }
            if *op == operation && via_column == via)
    };
    let hop = |part: &'p PolicyExpr| -> Option<(Option<usize>, Vec<&'p PolicyExpr>)> {
        let conds: Vec<&PolicyExpr> = match part {
            PolicyExpr::And(conds) => conds.iter().collect(),
            part => vec![part],
        };
        let mut hops = conds.iter().filter(|c| is_hop(c));
        let Some(PolicyExpr::Inherits { max_depth, .. }) = hops.next() else {
            return None;
        };
        if hops.next().is_some() {
            return None;
        }
        let guards = conds.into_iter().filter(|c| !is_hop(c)).collect();
        Some((*max_depth, guards))
    };
    let mut hops = parts.iter().filter_map(|part| hop(part).map(|h| (part, h)));
    let (hop_part, (depth, guards)) = hops.next()?;
    if hops.next().is_some() {
        return None;
    }
    let base: Vec<&PolicyExpr> = parts
        .iter()
        .filter(|part| !std::ptr::eq(*part, hop_part))
        .collect();
    base.iter()
        .chain(&guards)
        .all(|part| !inherits(part))
        .then_some(ParentChain {
            base,
            guards,
            depth,
        })
}

/// Rows as of a past position ([`Ctx::past_by_id`]).
struct Past {
    /// Those not changed since.
    now: String,
    /// The images of those changed since.
    before: String,
}

struct ParentChain<'p> {
    base: Vec<&'p PolicyExpr>,
    guards: Vec<&'p PolicyExpr>,
    depth: Option<usize>,
}

fn inherits(policy: &PolicyExpr) -> bool {
    match policy {
        PolicyExpr::Inherits { .. }
        | PolicyExpr::InheritsReferencing { .. }
        | PolicyExpr::InheritsFrom { .. } => true,
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => parts.iter().any(inherits),
        PolicyExpr::Not(inner) => inherits(inner),
        PolicyExpr::Exists { condition, .. } => inherits(condition),
        _ => false,
    }
}

/// The part each of `compiled`'s projected columns is read in: a partial
/// selection names a large-capable column of the root table of a plain row
/// query, read in a part its kind has.
fn partial_projection(
    schema: &Schema,
    table: &str,
    partial: &[crate::query::PartialSelect],
    compiled: &Compiled,
) -> Result<Vec<Option<crate::query::Part>>, Error> {
    use crate::query::Part;
    use jazz_types::large_values::LargeValueKind as Kind;
    if compiled.aggregate || compiled.union || compiled.joined > 0 {
        return Err(unsupported(
            "partial large-value selections in aggregate, union or joined queries",
        ));
    }
    let table = schema.table(table)?;
    let mut out = vec![None; compiled.projection.len()];
    for selected in partial {
        let column = table
            .column(&selected.column)
            .filter(|column| crate::large::large_capable(column))
            .ok_or_else(|| {
                query_error(format!(
                    "partial selection of {:?} needs a text, bytes or JSON column",
                    selected.column
                ))
            })?;
        let kind = crate::large::kind(column);
        let fits = matches!(
            (&selected.part, kind),
            (Part::Bytes { .. }, Kind::Bytes)
                | (Part::TextUtf16 { .. } | Part::TextUtf8 { .. }, Kind::String)
                | (Part::JsonPointer(_), Kind::Json)
        );
        if !fits {
            return Err(query_error(format!(
                "partial selection of {:?} does not fit its column's kind",
                selected.column
            )));
        }
        if let Part::Bytes { from, to } | Part::TextUtf16 { from, to } | Part::TextUtf8 { from, to } =
            &selected.part
            && from > to
        {
            return Err(query_error(format!(
                "partial selection of {:?} ends before it starts",
                selected.column
            )));
        }
        // A compilation that projects no such column (one reading only the
        // rows' ids) reads none of it.
        let Some(index) = compiled
            .projection
            .iter()
            .position(|(name, ..)| *name == column.name)
        else {
            continue;
        };
        out[index] = Some(selected.part.clone());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{outer_key_only, plain_exists, semi_join};
    use crate::query::{
        RecursionBound, RelationCmpOp, RelationColumnRef, RelationExpr, RelationJoinCondition,
        RelationJoinKind, RelationKeyRef, RelationPredicate, RelationRowIdRef, RelationValueRef,
    };

    fn scan(table: &str) -> RelationExpr {
        RelationExpr::TableScan {
            table: table.to_owned(),
            alias: None,
        }
    }

    fn filter(input: RelationExpr, predicate: RelationPredicate) -> RelationExpr {
        RelationExpr::Filter {
            input: Box::new(input),
            predicate,
        }
    }

    fn eq(column: &str, right: RelationValueRef) -> RelationPredicate {
        RelationPredicate::Cmp {
            left: RelationColumnRef::unscoped(column),
            op: RelationCmpOp::Eq,
            right,
        }
    }

    fn outer_id() -> RelationValueRef {
        RelationValueRef::RowId(RelationRowIdRef::Outer)
    }

    fn literal() -> RelationValueRef {
        RelationValueRef::Literal(serde_json::json!("viewer"))
    }

    fn gather(seed: RelationExpr) -> RelationExpr {
        RelationExpr::Gather {
            seed: Box::new(seed),
            step: Box::new(filter(
                scan("edges"),
                eq("child", RelationValueRef::RowId(RelationRowIdRef::Frontier)),
            )),
            frontier_key: RelationKeyRef::RowId(RelationRowIdRef::Current),
            bound: RecursionBound::MaxDepth(8),
            dedupe_key: vec![RelationKeyRef::RowId(RelationRowIdRef::Current)],
        }
    }

    fn joined(left: RelationExpr, right: RelationExpr) -> RelationExpr {
        RelationExpr::Join {
            left: Box::new(left),
            right: Box::new(right),
            on: vec![RelationJoinCondition {
                left: RelationColumnRef::unscoped("id"),
                right: RelationColumnRef::unscoped("team"),
            }],
            join_kind: RelationJoinKind::Inner,
        }
    }

    #[test]
    fn a_column_without_an_alias_is_found() {
        use super::bare_column;
        for sql in [
            r#"(p."name" IS ?1) AND 'a "b"' = m."org""#,
            r#"EXISTS (SELECT 1 FROM "t" AS e WHERE e."org" = p."org")"#,
        ] {
            assert_eq!(bare_column(sql), None, "{sql}");
        }
        let bare = r#"(p."org" = ?1 AND ("name" IS ?2))"#;
        assert_eq!(bare_column(bare), Some(r#""name""#));
    }

    /// White-box: the schema refuses most correlations the lift must not
    /// take (under OR, in a gather seed), so only the precondition itself
    /// shows that the compiler would keep them per-row EXISTS too.
    #[test]
    fn only_a_lone_conjoined_row_id_key_is_lifted() {
        let keyed = filter(
            scan("grants"),
            RelationPredicate::And(vec![eq("resource", outer_id()), eq("role", literal())]),
        );
        assert!(outer_key_only(&keyed));
        // Below a join with a gather of the session's teams.
        assert!(outer_key_only(&filter(
            joined(
                gather(filter(scan("teams"), eq("member", literal()))),
                scan("grants")
            ),
            eq("resource", outer_id()),
        )));

        let under_or = filter(
            scan("grants"),
            RelationPredicate::Or(vec![eq("resource", outer_id()), eq("role", literal())]),
        );
        let under_not = filter(
            scan("grants"),
            RelationPredicate::Not(Box::new(eq("resource", outer_id()))),
        );
        let second_outer_column = filter(
            scan("grants"),
            RelationPredicate::And(vec![
                eq("resource", outer_id()),
                eq(
                    "role",
                    RelationValueRef::OuterColumn(RelationColumnRef::unscoped("label")),
                ),
            ]),
        );
        let in_gather_seed = joined(
            gather(filter(scan("teams"), eq("id", outer_id()))),
            scan("grants"),
        );
        let not_equal = filter(
            scan("grants"),
            RelationPredicate::Cmp {
                left: RelationColumnRef::unscoped("resource"),
                op: RelationCmpOp::Ne,
                right: outer_id(),
            },
        );
        let other_outer_column = filter(
            scan("grants"),
            eq(
                "resource",
                RelationValueRef::OuterColumn(RelationColumnRef::unscoped("parent")),
            ),
        );
        for (name, rel) in [
            ("under OR", under_or),
            ("under NOT", under_not),
            ("with a second outer column", second_outer_column),
            ("in a gather seed", in_gather_seed),
            ("not equal", not_equal),
            ("on another outer column", other_outer_column),
        ] {
            assert!(!outer_key_only(&rel), "{name}");
        }
    }

    #[test]
    fn nested_exists_conditions_join_into_one_level() {
        let inner = semi_join(
            r#""b" AS b"#.to_owned(),
            vec!["b.x = a.id".to_owned(), "b.s IS 'W) WHERE ('".to_owned()],
        );
        let outer = semi_join(
            r#""a" AS a"#.to_owned(),
            vec!["(a._state & 2) = 0".to_owned(), inner],
        );
        assert_eq!(
            outer,
            r#"EXISTS (SELECT 1 FROM "a" AS a, "b" AS b WHERE ((a._state & 2) = 0 AND (b.x = a.id AND b.s IS 'W) WHERE (')))"#
        );
        // A subquery source keeps its own WHERE.
        let sourced =
            r#"EXISTS (SELECT 1 FROM (SELECT * FROM "c" WHERE k = 1) AS c WHERE c.v = 2)"#;
        assert_eq!(
            plain_exists(sourced),
            Some((r#"(SELECT * FROM "c" WHERE k = 1) AS c"#, "c.v = 2"))
        );
    }

    #[test]
    fn only_a_single_bare_exists_is_joined_in() {
        for sql in [
            "EXISTS (SELECT 1 FROM a WHERE x) OR EXISTS (SELECT 1 FROM b WHERE y)",
            "NOT EXISTS (SELECT 1 FROM a WHERE x)",
            "EXISTS (SELECT 1 FROM a WHERE x LIMIT 1)",
            "EXISTS (SELECT 1 FROM json_each(?1) WHERE value = 3) AND 1",
            "EXISTS (SELECT 1 FROM json_each(t.a) WHERE value = 3)",
        ] {
            assert_eq!(plain_exists(sql), None, "{sql}");
        }
    }

    /// A creator seek has the value of the comparison it replaced on every
    /// row, a row whose stored code is NULL included: true or false, never
    /// NULL, so a bare `NOT` or `OR` around it selects the same rows.
    /// (The compiler's own `NOT` is `NOT COALESCE(.., 0)`, which would hide
    /// a NULL; the seek does not lean on that.)
    #[cfg(feature = "sqlite")]
    #[test]
    fn a_creator_seek_reads_as_the_comparison_it_replaced() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE _jazz_authors (n INTEGER PRIMARY KEY, account BLOB);
             INSERT INTO _jazz_authors VALUES (1, X'0A'), (2, X'0A'), (3, X'0B');
             CREATE TABLE t (id INTEGER, code);
             INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, NULL), (5, 9);",
        )
        .unwrap();
        let old = "((SELECT account FROM _jazz_authors WHERE n = t.code) IS ?1)";
        let new = super::creator_seek("t.code", "?1");
        // alice (two codes), bob, and an account with no code.
        for account in [[0x0a], [0x0b], [0x0c]] {
            for wrap in ["{}", "NOT {}", "({} OR 0)", "NOT ({} OR 0)", "({} AND 1)"] {
                let values = |check: &str| -> Vec<(i64, Option<i64>)> {
                    let sql = format!(
                        "SELECT id, {} FROM t ORDER BY id",
                        wrap.replace("{}", check)
                    );
                    let mut statement = conn.prepare(&sql).unwrap();
                    statement
                        .query_map([account.to_vec()], |r| Ok((r.get(0)?, r.get(1)?)))
                        .unwrap()
                        .map(Result::unwrap)
                        .collect()
                };
                assert_eq!(values(&new), values(old), "{wrap} for account {account:?}");
            }
        }
    }
}
