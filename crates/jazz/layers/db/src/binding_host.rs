//! The host-agnostic half of a JavaScript binding (WASM or Node).
//!
//! A binding receives bytes, strings and an options object from JavaScript,
//! calls the database, and hands back bytes, handles and futures. Everything
//! between those edges lives here, so the browser and Node bindings decide
//! nothing on their own: they convert their host's values (through
//! [`HostObject`]), park futures on [`Progress`], and carry sync frames.
//!
//! The database runs every operation to completion synchronously. Only reads
//! and write fates that need the server wait, and they complete on a later
//! tick or write; [`Progress`] is how those waits learn to poll again.

#[cfg(feature = "sqlite")]
use crate::storage::DefaultConnection;
use crate::storage::SqlConnection;
use jazz_types::identity::SelfSignedCheck;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use jazz_model::model::transaction::{OpenTransactionId, TransactionId};
use jazz_model::query::Query;
use jazz_model::schema::JazzSchema;
use jazz_model::tx::{DurabilityTier, TxId};
use jazz_protocol::protocol::{
    BranchSelector, BranchViewBase, PermissionAdvice, PermissionAdviceAction, ReadViewSpec,
};
use jazz_types::ids::{AuthorSubject, AuthorSubjectError, NodeUuid, RowUuid};
use jazz_types::records::Value;
use jazz_types::time::TxTime;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::binding_args;
use crate::db::{
    Db, DbConfig, DbIdentity, DeleteOptions, Error, ErrorCode, ExactWriteTarget, FirstLoad,
    InsertOptions, LargeValueStagingPolicy, LargeValueUpdate, ReadOpts, ReadTier, RemoteLinkHint,
    RestoreOptions, SeededRowIdSource, SerializedReadResult, StreamingMutationKind,
    StreamingValueUpload, SubscriberId, SubscriptionEvent, SubscriptionStream, TransportError,
    UnreadableRow, UpdateOptions, UpsertOptions, Upstream, WireTransport, WireTransportAdapter,
    WriteHandle, WriteIdentity, block_on,
};

/// Named cells, as the binding codec decodes them.
pub type Cells = BTreeMap<String, Value>;

// ---- errors ---------------------------------------------------------------------

/// Why a binding call failed.
#[derive(Debug)]
pub enum HostError {
    /// The database refused: a host shows the stable [`ErrorCode`] with it.
    Engine(Error),
    /// A malformed argument, caught before the database saw the call.
    Argument(String),
}

impl From<Error> for HostError {
    fn from(error: Error) -> Self {
        Self::Engine(error)
    }
}

impl From<String> for HostError {
    fn from(message: String) -> Self {
        Self::Argument(message)
    }
}

impl From<postcard::Error> for HostError {
    fn from(error: postcard::Error) -> Self {
        Self::Argument(format!("binding codec: {error}"))
    }
}

impl From<&str> for HostError {
    fn from(message: &str) -> Self {
        Self::Argument(message.to_owned())
    }
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Engine(error) => error.fmt(f),
            Self::Argument(message) => f.write_str(message),
        }
    }
}

/// The result of a binding call.
pub type HostResult<T> = Result<T, HostError>;

/// A binding call for an engine feature the SQLite engine does not have yet.
pub fn not_supported(what: &str) -> HostError {
    HostError::Engine(Error::new(
        ErrorCode::Query,
        format!("{what} is not supported yet"),
    ))
}

// ---- host values ------------------------------------------------------------------

/// A JavaScript options object as the host sees it. `undefined` and `null`
/// properties read as absent, except through [`HostObject::has`], which
/// rejects removed fields by presence.
pub trait HostObject {
    /// One property value.
    type Value;

    /// The property, or `None` when absent, `undefined` or `null` (or when
    /// the object itself is).
    fn get(&self, name: &str) -> HostResult<Option<Self::Value>>;
    /// Whether the object has the property at all, even as `undefined`.
    fn has(&self, name: &str) -> HostResult<bool>;
    /// A byte array (`Uint8Array`) property value.
    fn bytes(value: &Self::Value) -> HostResult<Vec<u8>>;
    /// A number property value.
    fn number(value: &Self::Value) -> Option<f64>;
    /// A string property value.
    fn string(value: &Self::Value) -> Option<String>;
    /// A boolean property value.
    fn boolean(value: &Self::Value) -> Option<bool>;
    /// A structured property value, through serde.
    fn decode<T: DeserializeOwned>(value: Self::Value) -> HostResult<T>;
}

/// JSON options: byte arrays are arrays of numbers. Node passes JSON, and
/// tests use it.
impl HostObject for serde_json::Value {
    type Value = serde_json::Value;

    fn get(&self, name: &str) -> HostResult<Option<serde_json::Value>> {
        Ok(self.get(name).filter(|value| !value.is_null()).cloned())
    }

    fn has(&self, name: &str) -> HostResult<bool> {
        Ok(self
            .as_object()
            .is_some_and(|object| object.contains_key(name)))
    }

    fn bytes(value: &serde_json::Value) -> HostResult<Vec<u8>> {
        serde_json::from_value(value.clone())
            .map_err(|error| HostError::Argument(format!("expected bytes: {error}")))
    }

    fn number(value: &serde_json::Value) -> Option<f64> {
        value.as_f64()
    }

    fn string(value: &serde_json::Value) -> Option<String> {
        value.as_str().map(str::to_owned)
    }

    fn boolean(value: &serde_json::Value) -> Option<bool> {
        value.as_bool()
    }

    fn decode<T: DeserializeOwned>(value: serde_json::Value) -> HostResult<T> {
        serde_json::from_value(value).map_err(|error| HostError::Argument(error.to_string()))
    }
}

fn row_uuid(bytes: &[u8]) -> HostResult<RowUuid> {
    Ok(binding_args::row_uuid(bytes)?)
}

fn author(bytes: &[u8]) -> HostResult<AuthorSubject> {
    Ok(binding_args::author_subject(bytes)?)
}

fn checked_u64(value: f64, name: &str) -> HostResult<u64> {
    Ok(binding_args::checked_u64(value, name)?)
}

/// Named cells from the binding codec.
pub fn decode_cells(bytes: &[u8]) -> HostResult<Cells> {
    crate::binding_codec::decode_named_cells(bytes)
        .map_err(|error| HostError::Argument(format!("decode cells: {error}")))
}

/// An open transaction's id, as the host spells it.
pub fn open_transaction(id: &str) -> HostResult<OpenTransactionId> {
    Ok(id.parse::<OpenTransactionId>()?)
}

/// Session claims for `author`, from a JSON object.
pub fn claims(author: AuthorSubject, claims: serde_json::Value) -> HostResult<Cells> {
    Ok(binding_args::policy_claims(&author, claims)?)
}

// ---- options -------------------------------------------------------------------------

/// Resolves author bytes to the subject a write or read runs as.
type AuthorOf<'a> = &'a dyn Fn(&[u8]) -> HostResult<AuthorSubject>;

/// Resolves author bytes to the session a write runs as, with its claims.
type SessionOf<'a> = &'a dyn Fn(&[u8]) -> HostResult<WriteIdentity>;

/// A session with no claims of its own: the options alone carry none.
fn unclaimed_session(bytes: &[u8]) -> HostResult<WriteIdentity> {
    Ok(WriteIdentity::session(author(bytes)?, BTreeMap::new()))
}

fn write_identity<O: HostObject>(
    options: &O,
    author: AuthorOf<'_>,
    session: SessionOf<'_>,
) -> HostResult<WriteIdentity> {
    match (options.get("author")?, options.get("attribution")?) {
        (Some(_), Some(_)) => {
            Err("write identity cannot contain both author and attribution".into())
        }
        (Some(value), None) => session(&O::bytes(&value)?),
        (None, Some(value)) => Ok(WriteIdentity::Attribution(author(&O::bytes(&value)?)?)),
        (None, None) => Ok(WriteIdentity::Database),
    }
}

fn write_timestamp<O: HostObject>(options: &O) -> HostResult<Option<u64>> {
    options
        .get("updatedAtMs")?
        .map(|value| {
            let value = O::number(&value).ok_or("updatedAtMs must be a number")?;
            checked_u64(value, "updatedAtMs")
        })
        .transpose()
}

fn exact_target<O: HostObject>(options: &O) -> HostResult<ExactWriteTarget> {
    Ok(options
        .get("branch")?
        .map(|branch| O::decode(branch).map(ExactWriteTarget::Branch))
        .transpose()?
        .unwrap_or_default())
}

fn branch_view_target<O: HostObject>(options: &O) -> HostResult<crate::db::WriteTarget> {
    match (options.get("head")?, options.get("base")?) {
        (Some(head), base) => Ok(crate::db::WriteTarget::BranchView {
            head: O::decode(head)?,
            base: base.map(O::decode).transpose()?,
        }),
        (None, None) => Ok(Default::default()),
        (None, Some(_)) => Err("branch view base requires a head selector".into()),
    }
}

/// `{ rowId?, author?, attribution?, branch?, updatedAtMs? }`.
pub fn insert_options<O: HostObject>(options: &O) -> HostResult<InsertOptions> {
    insert_options_as(options, &author, &unclaimed_session)
}

fn insert_options_as<O: HostObject>(
    options: &O,
    author: AuthorOf<'_>,
    session: SessionOf<'_>,
) -> HostResult<InsertOptions> {
    Ok(InsertOptions {
        row_id: options
            .get("rowId")?
            .map(|row| row_uuid(&O::bytes(&row)?))
            .transpose()?,
        identity: write_identity(options, author, session)?,
        target: exact_target(options)?,
        updated_at_ms: write_timestamp(options)?,
        add_creator_as_member: options
            .get("addCreatorAsMember")?
            .map(|value| {
                O::boolean(&value).ok_or_else(|| {
                    HostError::Argument("addCreatorAsMember must be a boolean".into())
                })
            })
            .transpose()?,
    })
}

/// `{ author?, attribution?, head?, base?, updatedAtMs? }`.
pub fn update_options<O: HostObject>(options: &O) -> HostResult<UpdateOptions> {
    update_options_as(options, &author, &unclaimed_session)
}

fn update_options_as<O: HostObject>(
    options: &O,
    author: AuthorOf<'_>,
    session: SessionOf<'_>,
) -> HostResult<UpdateOptions> {
    Ok(UpdateOptions {
        identity: write_identity(options, author, session)?,
        target: branch_view_target(options)?,
        updated_at_ms: write_timestamp(options)?,
    })
}

/// `{ head?, base?, updatedAtMs? }` of a partial-value update. Its identity
/// is the binding's (or the transaction's), so `author` and `attribution`
/// are refused rather than ignored.
fn large_value_update_options<O: HostObject>(options: &O) -> HostResult<UpdateOptions> {
    if options.has("author")? || options.has("attribution")? {
        return Err(
            "partial-value update options take no author or attribution: the write is the binding's own"
                .into(),
        );
    }
    Ok(UpdateOptions {
        target: branch_view_target(options)?,
        updated_at_ms: write_timestamp(options)?,
        ..Default::default()
    })
}

/// As [`update_options`]; the removed `branch` field is rejected even when
/// `undefined`, so untyped callers cannot write to the root by accident.
pub fn upsert_options<O: HostObject>(options: &O) -> HostResult<UpsertOptions> {
    upsert_options_as(options, &author, &unclaimed_session)
}

fn upsert_options_as<O: HostObject>(
    options: &O,
    author: AuthorOf<'_>,
    session: SessionOf<'_>,
) -> HostResult<UpsertOptions> {
    if options.has("branch")? {
        return Err(
            "upsert option `branch` is not supported; use `head` (and optional `base`) for a branch view"
                .into(),
        );
    }
    Ok(UpsertOptions {
        identity: write_identity(options, author, session)?,
        target: branch_view_target(options)?,
        updated_at_ms: write_timestamp(options)?,
    })
}

/// As [`update_options`].
pub fn delete_options<O: HostObject>(options: &O) -> HostResult<DeleteOptions> {
    delete_options_as(options, &author, &unclaimed_session)
}

fn delete_options_as<O: HostObject>(
    options: &O,
    author: AuthorOf<'_>,
    session: SessionOf<'_>,
) -> HostResult<DeleteOptions> {
    let options = update_options_as(options, author, session)?;
    Ok(DeleteOptions {
        identity: options.identity,
        target: options.target,
        updated_at_ms: options.updated_at_ms,
    })
}

/// As [`insert_options`] without a row id.
pub fn restore_options<O: HostObject>(options: &O) -> HostResult<RestoreOptions> {
    restore_options_as(options, &author, &unclaimed_session)
}

fn restore_options_as<O: HostObject>(
    options: &O,
    author: AuthorOf<'_>,
    session: SessionOf<'_>,
) -> HostResult<RestoreOptions> {
    Ok(RestoreOptions {
        identity: write_identity(options, author, session)?,
        target: exact_target(options)?,
        updated_at_ms: write_timestamp(options)?,
    })
}

/// `{ read_view? | readView?, tier?, include_deleted?, first_load_remote_wait_ms?, splices?,
/// backlog_rows?, as_of_ms? }`. A read as of an exact position
/// ([`crate::db::AsOf::Position`]) is Rust's alone: `as_of_position` is
/// refused, not read as a present read.
pub fn read_opts<O: HostObject>(options: &O) -> HostResult<ReadOpts> {
    let mut opts = ReadOpts::default();
    for name in ["read_view", "readView"] {
        if let Some(view) = options.get(name)? {
            opts.read_view = O::decode::<ReadViewSpec>(view)
                .map_err(|error| HostError::Argument(format!("invalid read_view: {error}")))?;
            break;
        }
    }
    if let Some(tier) = options.get("tier")? {
        let tier = O::string(&tier).ok_or("tier must be a string")?;
        opts.tier = binding_args::read_tier(&tier)?;
    }
    if let Some(include_deleted) = options.get("include_deleted")? {
        opts.read_view.include_deleted =
            O::boolean(&include_deleted).ok_or("include_deleted must be a boolean")?;
    }
    if let Some(wait) = options.get("first_load_remote_wait_ms")? {
        let timeout_ms = match O::number(&wait) {
            Some(ms) if ms.is_finite() && ms >= 0.0 => ms.floor() as u64,
            _ => {
                return Err(
                    "first_load_remote_wait_ms must be a non-negative number of milliseconds"
                        .into(),
                );
            }
        };
        if opts.tier == ReadTier::LocalFirst {
            opts.first_load = FirstLoad::WaitForRemote { timeout_ms };
        }
    }
    if let Some(splices) = options.get("splices")? {
        opts.splices = O::decode::<Vec<String>>(splices)
            .map_err(|_| HostError::Argument("splices must be an array of column names".into()))?;
    }
    if let Some(rows) = options.get("backlog_rows")? {
        opts.backlog_rows = Some(backlog_rows(O::number(&rows))?);
    }
    if let Some(ms) = options.get("as_of_ms")? {
        opts.as_of = Some(crate::db::AsOf::Time(whole_number(
            O::number(&ms),
            "as_of_ms must be a non-negative whole number of Unix milliseconds",
        )?));
    }
    if options.get("as_of_position")?.is_some() {
        return Err(HostError::Argument(
            "as_of_position is not a read option: read as of a time with as_of_ms".into(),
        ));
    }
    Ok(opts)
}

/// A whole, non-negative number a host passes, or `error`.
fn whole_number(value: Option<f64>, error: &str) -> HostResult<u64> {
    match value {
        Some(n) if n.is_finite() && n >= 0.0 && n.fract() == 0.0 && n <= u64::MAX as f64 => {
            Ok(n as u64)
        }
        _ => Err(HostError::Argument(error.to_owned())),
    }
}

/// A backlog limit as a host passes it: a whole number of rows, at least 1.
fn backlog_rows(rows: Option<f64>) -> HostResult<std::num::NonZeroUsize> {
    rows.filter(|rows| rows.is_finite() && rows.fract() == 0.0 && *rows >= 1.0)
        .and_then(|rows| std::num::NonZeroUsize::new(rows.min(usize::MAX as f64) as usize))
        .ok_or_else(|| {
            HostError::Argument(
                "backlog_rows must be a whole number of rows, at least 1: a subscription's \
                 backlog cannot be unbounded"
                    .into(),
            )
        })
}

/// A transaction kind: `"mergeable"`, or `"serializable"` (also spelled
/// `"exclusive"`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransactionKind {
    /// Concurrent commits merge.
    Mergeable,
    /// Commits only if nothing it read or wrote changed.
    Serializable,
}

impl TransactionKind {
    /// Parse the host's spelling.
    pub fn parse(kind: &str) -> HostResult<Self> {
        match kind {
            "mergeable" => Ok(Self::Mergeable),
            "exclusive" | "serializable" => Ok(Self::Serializable),
            _ => Err(HostError::Argument(format!(
                "unknown transaction kind {kind}"
            ))),
        }
    }
}

/// The host's name for a permission advice.
pub fn advice_str(advice: PermissionAdvice) -> &'static str {
    match advice {
        PermissionAdvice::Allowed => "allowed",
        PermissionAdvice::Denied => "denied",
        PermissionAdvice::Unknown => "unknown",
    }
}

// ---- opening ---------------------------------------------------------------------------

/// The open configuration a host passes as postcard bytes.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OpenConfig {
    /// The database's node and author.
    pub identity: OpenIdentity,
    /// Seed for deterministic row ids (tests).
    pub row_id_seed: Option<u64>,
    /// Whether the replica keeps full history. Every store keeps full
    /// history, so either value opens the same store (not an authority).
    pub history_complete: bool,
    /// The public `initialSyncFlushEvery` option. Each applied batch commits
    /// on its own, so there is nothing to tune and any value is accepted.
    pub initial_sync_flush_every: Option<u32>,
    /// The app's schema versions and migrations as JSON (a deployment's
    /// `schemas` and `migrations`), which the binding lowers into
    /// [`DbConfig::with_migrations`] (SPEC 10.7).
    pub migrations: Option<Vec<u8>>,
    /// The node SYSTEM provenance names when it is not `identity.node`: a
    /// backend that draws a fresh node per open keeps one stable subject.
    pub system_node: Option<NodeUuid>,
}

/// The identity in an [`OpenConfig`].
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct OpenIdentity {
    /// This replica's node.
    pub node: NodeUuid,
    /// The author it writes as.
    pub author: AuthorSubject,
}

impl From<OpenIdentity> for DbIdentity {
    fn from(identity: OpenIdentity) -> Self {
        Self {
            node: identity.node,
            author: identity.author,
        }
    }
}

/// Decode a public schema (JSON bytes) and an [`OpenConfig`] (postcard).
pub fn decode_open(schema: &[u8], config: &[u8]) -> HostResult<(JazzSchema, OpenConfig)> {
    let schema = decode_schema(schema)?;
    let config: OpenConfig = postcard::from_bytes(config)
        .map_err(|error| HostError::Argument(format!("decode open config: {error}")))?;
    Ok((schema, config))
}

/// Decode a public schema (JSON bytes).
pub fn decode_schema(schema: &[u8]) -> HostResult<JazzSchema> {
    Ok(jazz_model::model::public_schema_convert::decode_public_schema_json(schema)?)
}

/// [`decode_schema`], refusing too what a deployment may not introduce
/// (`check_deployable_policies`, `check_deployable_json_schemas`): what
/// `jazz-tools validate` checks. Opening a store decodes its schema with
/// [`decode_schema`] alone.
pub fn validate_deployable_schema(schema: &[u8]) -> HostResult<JazzSchema> {
    use jazz_model::model::public_schema_convert::{
        check_deployable_json_schemas, check_deployable_policies,
    };
    let decoded = decode_schema(schema)?;
    check_deployable_policies(decoded.public_schema())
        .and_then(|()| check_deployable_json_schemas(decoded.public_schema()))
        .map_err(|error| format!("compile public schema: {error}"))?;
    Ok(decoded)
}

/// How long a Remote one-shot read waits for the server to cover it
/// without progress before failing with `NotObserved` (see
/// [`CoverageBudget`]). It is awake time: time the process spent
/// suspended does not count.
pub const REMOTE_READ_COVERAGE_BUDGET: std::time::Duration = std::time::Duration::from_secs(15);

/// A Remote read never waits for the server's coverage longer than this
/// many budgets, however steadily the writes ahead of it settle.
pub const REMOTE_READ_COVERAGE_CAP: u32 = 10;

/// How often a waiting Remote read's budget asks to be woken to see that
/// the process is still running (see [`CoverageBudget`]).
pub const REMOTE_READ_AWAKE_PROBE: std::time::Duration = std::time::Duration::from_secs(1);

/// How late a wake may come before the budget takes the process to have
/// been suspended (frozen between serverless requests, a stopped process,
/// a backgrounded app).
pub const REMOTE_READ_LATE_WAKE: std::time::Duration = std::time::Duration::from_millis(500);

/// How much awake time a budget still allows after a suspension, however
/// little was left: the answer may be among the messages that arrived
/// while the process was suspended, and the host reads them first.
pub const REMOTE_READ_AFTER_SUSPEND: std::time::Duration = std::time::Duration::from_secs(1);

/// A Remote read's wait for the server's coverage, spent once `budget`
/// passes with no progress toward its answer: from its first wait, and
/// again from each fate the upstream gives one of the commits this
/// replica had pending when the read began. It is spent regardless after
/// [`REMOTE_READ_COVERAGE_CAP`] budgets.
///
/// The server answers a read after the commits staged before it (it
/// applies a session's messages in order, so the read sees the writer's
/// own writes): a read right after a burst of N writes waits for all N to
/// be applied and settled, which takes time growing with N however healthy
/// the link. Each of them settling shows the server working through what
/// is ahead of the read, so the budget measures a stalled server, not a
/// busy one. Commits staged after the read, and the sessions' commits a
/// relay carries, are not ahead of it and do not count. With nothing
/// settling (a silent server, a lost link, nothing ahead of the read) it
/// is a plain budget of awake time.
///
/// Awake time: a waiting budget asks to be woken every
/// [`REMOTE_READ_AWAKE_PROBE`]. A check that comes more than
/// [`REMOTE_READ_LATE_WAKE`] after the wake it asked for finds the
/// process was suspended (a serverless function frozen between requests),
/// and counts only the time up to that wake: the server cannot be blamed
/// for time this process was not running to hear it. After such a check
/// the budget lasts at least [`REMOTE_READ_AFTER_SUSPEND`] more, so the
/// messages that arrived meanwhile are read before it fails. A host whose
/// wakes all come late still spends it, one probe per wake, so it waits
/// at most about one wake per second of budget. On `wasm32`
/// (browsers) the budget is wall-clock: a hidden tab's timers are
/// throttled by up to a minute, which would look like a suspension and
/// stretch the budget many times over.
pub struct CoverageBudget<
    N,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    db: Rc<Db<Driver>>,
    budget: std::time::Duration,
    now: N,
    /// The awake clock, from the first check.
    clock: std::cell::Cell<Option<AwakeClock>>,
    /// From the first check: the awake time the read began at, the
    /// settled count then, and how many commits were ahead of it.
    began: std::cell::Cell<Option<(std::time::Duration, u64, u64)>>,
    /// The awake time the wait last made progress at, and the settled
    /// count then.
    since: std::cell::Cell<Option<(std::time::Duration, u64)>>,
}

/// A budget's count of awake time (see [`CoverageBudget`]).
#[derive(Clone, Copy)]
struct AwakeClock {
    /// When it last checked.
    last: web_time::Instant,
    /// The wake it asked for then.
    wake: web_time::Instant,
    /// Awake time counted so far.
    awake: std::time::Duration,
    /// The awake time it lasts at least until, after a suspension.
    not_before: std::time::Duration,
}

impl<N: Fn() -> web_time::Instant, Driver: SqlConnection + Send> CoverageBudget<N, Driver> {
    /// A budget for a read on `db`, with `now` as its clock.
    pub fn new(db: Rc<Db<Driver>>, budget: std::time::Duration, now: N) -> Self {
        Self {
            db,
            budget,
            now,
            clock: std::cell::Cell::new(None),
            began: std::cell::Cell::new(None),
            since: std::cell::Cell::new(None),
        }
    }

    /// Whether the budget is spent; the first call starts it.
    pub fn spent(&self) -> bool {
        let now = (self.now)();
        let mut clock = match self.clock.get() {
            None => AwakeClock {
                last: now,
                wake: now,
                awake: std::time::Duration::ZERO,
                not_before: std::time::Duration::ZERO,
            },
            Some(clock) => {
                let mut clock = clock;
                let gap = now.saturating_duration_since(clock.last);
                if cfg!(not(target_arch = "wasm32")) && now > clock.wake + REMOTE_READ_LATE_WAKE {
                    // Suspended: count the time up to the wake it asked for.
                    // The time after it is granted once, not again on each
                    // late wake: a host whose every wake is late (an event
                    // loop blocked by sync work) still spends the budget,
                    // a probe per wake.
                    let before = clock.awake;
                    clock.awake += clock.wake.saturating_duration_since(clock.last);
                    if clock.not_before <= before {
                        clock.not_before = clock.awake + REMOTE_READ_AFTER_SUSPEND;
                    }
                } else {
                    clock.awake += gap;
                }
                clock.last = now;
                clock
            }
        };
        let awake = clock.awake;
        let (began, base, ahead) = match self.began.get() {
            Some(began) => began,
            None => {
                let (settled, pending) = self.db.own_upload_progress();
                let began = (awake, settled, pending);
                self.began.set(Some(began));
                began
            }
        };
        // Fates arrive in commit order: once as many have come as were
        // ahead of the read, later ones are for commits behind it.
        let settled = self.db.settled_upstream().min(base + ahead);
        let since = match self.since.get() {
            Some((since, seen)) if seen == settled => since,
            _ => {
                self.since.set(Some((awake, settled)));
                awake
            }
        };
        let cap = began + self.budget * REMOTE_READ_COVERAGE_CAP;
        let deadline = (since + self.budget).min(cap).max(clock.not_before);
        if awake >= deadline {
            self.clock.set(Some(clock));
            return true;
        }
        let left = deadline - awake;
        let wait = if cfg!(target_arch = "wasm32") {
            left
        } else {
            left.min(REMOTE_READ_AWAKE_PROBE)
        };
        clock.wake = now + wait;
        self.clock.set(Some(clock));
        self.db.wake_at(clock.wake);
        false
    }
}

/// How a host opens: the caller-controlled author, the backend's SYSTEM
/// author, or a verified self-signed author.
pub enum OpenAs<'a> {
    /// The configured author, which must not be a Jazz-reserved identity.
    Untrusted,
    /// A deliberate backend runtime: writes as SYSTEM and may attribute.
    Backend,
    /// A Jazz self-signed client identity, proven by `token`.
    SelfSigned {
        /// The signed capability.
        token: &'a str,
        /// The app it is for: the audience it was signed for.
        app_id: &'a str,
        /// The namespace the device account was founded in, when it is not
        /// the audience (a browser founds under its app's id and signs for
        /// its endpoint); `None` founds in the audience's.
        founding: Option<&'a str>,
        /// The author it claims.
        claimed_author: &'a str,
        /// The account's published composite key, for a composite token.
        published_key: Option<&'a [u8]>,
    },
}

fn untrusted_author(config: &OpenConfig) -> Result<(), AuthorSubjectError> {
    AuthorSubject::from_untrusted_canonical(config.identity.author.canonical()).map(|_| ())
}

/// Verify a self-signed proof for a device account founded in `founding` (see
/// [`OpenAs::SelfSigned`]).
pub fn verify_self_signed_founded(
    token: &str,
    app_id: &str,
    founding: Option<&str>,
    claimed_author: &str,
) -> HostResult<AuthorSubject> {
    verify_self_signed_until(token, app_id, founding, claimed_author, None)
        .map(|(author, _)| author)
}

fn now_seconds() -> HostResult<u64> {
    Ok(web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .map_err(|error| HostError::Argument(error.to_string()))?
        .as_secs())
}

/// Verify the proof and return its expiration in Unix seconds.
fn verify_self_signed_until(
    token: &str,
    app_id: &str,
    founding: Option<&str>,
    claimed_author: &str,
    published_key: Option<&[u8]>,
) -> HostResult<(AuthorSubject, u64)> {
    Ok(
        jazz_types::identity::verify_client_runtime_author_founded_with_key_until_at(
            token,
            founding,
            claimed_author,
            &SelfSignedCheck::at(app_id, now_seconds()?).with_key(published_key),
        )?,
    )
}

/// The account-bound device-account author `proof` proves `claimed_author` is,
/// and until when (Unix seconds).
fn verify_device_account(
    proof: &SelfSignedProof,
    claimed_author: &str,
) -> HostResult<(AuthorSubject, u64)> {
    let (author, expires_at) =
        jazz_types::identity::verify_client_runtime_author_founded_with_key_until_at(
            &proof.token,
            proof.founding.as_deref(),
            claimed_author,
            &SelfSignedCheck::at(&proof.app_id, now_seconds()?)
                .with_key(proof.published_key.as_deref()),
        )?;
    if author.principal_parts().0 != AuthorSubject::DEVICE_ACCOUNT_ISSUER
        || author.account_id().is_none()
    {
        return Err("session admission requires an account-bound device-account proof".into());
    }
    Ok((author, expires_at))
}

/// The identity `config` opens with under `how`, checked; and whether the
/// runtime is a trusted backend.
pub fn open_identity(config: &mut OpenConfig, how: OpenAs<'_>) -> HostResult<(DbIdentity, bool)> {
    match how {
        OpenAs::Untrusted => {
            untrusted_author(config).map_err(|error| HostError::Argument(error.to_string()))?;
            Ok((config.identity.into(), false))
        }
        OpenAs::Backend => {
            // Every caller-controlled field passes the ordinary ingress before
            // this explicit backend form derives SYSTEM.
            untrusted_author(config).map_err(|error| HostError::Argument(error.to_string()))?;
            Ok((
                DbIdentity {
                    node: config.identity.node,
                    author: AuthorSubject::SYSTEM,
                },
                true,
            ))
        }
        OpenAs::SelfSigned {
            token,
            app_id,
            founding,
            claimed_author,
            published_key,
        } => {
            config.identity.author =
                verify_self_signed_until(token, app_id, founding, claimed_author, published_key)?.0;
            Ok((config.identity.into(), false))
        }
    }
}

/// The [`DbConfig`] for `schema` under `config` and `identity`. It has no
/// chunk store: a binding's tick never fails for chunk-store I/O a later
/// tick retries, and hosts treat every tick error (including local storage
/// errors) as terminal.
pub fn db_config(schema: JazzSchema, config: &OpenConfig, identity: DbIdentity) -> DbConfig {
    let mut db_config = DbConfig::new(schema, identity);
    db_config.system_node = config.system_node;
    match config.row_id_seed {
        Some(seed) => db_config.with_id_source(SeededRowIdSource::new(seed)),
        None => db_config,
    }
}

/// Why a client may not open an app whose schema holds Jazz's system tables
/// (it declares end-to-end encryption) without encryption hooks: it would
/// write plaintext into the ciphertext columns, and the types generated
/// code gives those columns would hide that.
pub const ENCRYPTED_APP_REFUSAL: &str = "this client can't open an app that declares end-to-end \
    encryption yet: it has no encryption hooks, so it would store plaintext in the encrypted \
    columns. Deploy the app with `deploy` or the HTTP deploy route, and open it with a client \
    that has encryption";

/// Refuse to open `config`'s schema if it holds Jazz's system tables, which
/// only an encrypted app's schema does (a version that declares no
/// encryption keeps the tables once an earlier one added them), unless the
/// configuration installs encryption hooks built from an encrypted app's
/// declarations ([`DbConfig::with_e2ee`], [`crate::e2ee::E2eeHooks::built_from_encrypted_app`]). A
/// build without the `e2ee-client` feature has no hooks to install and
/// always refuses.
pub fn refuse_encrypted_app(config: &DbConfig) -> Result<(), Error> {
    if !config
        .schema
        .tables()
        .iter()
        .any(|table| jazz_model::schema::is_system_table(&table.name))
    {
        return Ok(());
    }
    #[cfg(feature = "e2ee-client")]
    if config
        .e2ee
        .as_ref()
        .is_some_and(|hooks| hooks.built_from_encrypted_app())
    {
        return Ok(());
    }
    Err(Error::new(ErrorCode::Schema, ENCRYPTED_APP_REFUSAL))
}

/// Open an in-memory database. `history_complete` needs nothing: every
/// SQLite store keeps full history. A schema with Jazz's system tables is
/// refused unless the configuration has encryption hooks
/// ([`refuse_encrypted_app`]).
#[cfg(feature = "sqlite")]
pub async fn open_memory(db_config: DbConfig) -> Result<Db, Error> {
    refuse_encrypted_app(&db_config)?;
    Db::open(db_config).await
}

/// Open a durable store in the SQLite file at `path` (see [`open_memory`]).
#[cfg(feature = "sqlite")]
pub async fn open_file(
    db_config: DbConfig,
    path: &std::path::Path,
    options: crate::db::FileOptions,
) -> Result<Db, Error> {
    refuse_encrypted_app(&db_config)?;
    Db::open_at(db_config, path, options).await
}

// ---- progress ------------------------------------------------------------------------

/// Wakers of futures waiting on sync progress: a server answer, a write's
/// fate, a subscription's next event. The database does not register
/// wakers; its waits complete when a later tick or write changes their
/// state, so every tick and every local write wakes all of them.
///
/// Closing the runtime closes its progress (`Progress::close`): a host
/// keeps a parked future until it settles (Node's queue of pending
/// promises, the browser's executor), so a wait nothing will complete any
/// more must end at close, not when the host's queue goes at thread exit.
#[derive(Clone, Default)]
pub struct Progress(Rc<ProgressState>);

#[derive(Default)]
struct ProgressState {
    wakers: RefCell<Vec<Waker>>,
    closed: Cell<bool>,
}

impl Progress {
    /// Wake `context`'s task on the next progress.
    fn park(&self, context: &Context<'_>) {
        let mut wakers = self.0.wakers.borrow_mut();
        if !wakers.iter().any(|waker| waker.will_wake(context.waker())) {
            wakers.push(context.waker().clone());
        }
    }

    /// Something may have progressed: every parked task polls again.
    pub fn wake_all(&self) {
        let wakers = std::mem::take(&mut *self.0.wakers.borrow_mut());
        for waker in wakers {
            waker.wake();
        }
    }

    /// The runtime closed: every parked future still pending fails
    /// "database is closed" at its next poll, dropping what it holds (the
    /// database among it), and every parked task is woken to poll.
    fn close(&self) {
        self.0.closed.set(true);
        self.wake_all();
    }

    /// Whether [`Self::close`] ran.
    fn is_closed(&self) -> bool {
        self.0.closed.get()
    }

    /// `future`, parking its waker here whenever it is pending.
    fn parked<T, F: Future<Output = HostResult<T>>>(&self, future: F) -> Parked<F> {
        Parked {
            future: Some(Box::pin(future)),
            progress: self.clone(),
            kick: None,
        }
    }
}

/// The error a parked future fails with once its runtime closed.
fn closed_error() -> HostError {
    HostError::Engine(Error::new(ErrorCode::Closed, "database is closed"))
}

/// A future that parks on [`Progress`] while pending, and fails once its
/// progress closed (see `Progress::close`).
pub struct Parked<F: Future> {
    /// `None` once it failed for a close.
    future: Option<Pin<Box<F>>>,
    progress: Progress,
    /// Asked for a tick after the future's first poll: what it queued for
    /// the upstream (a remote read, or a local-first read's refresh) goes
    /// out without waiting for unrelated work.
    kick: Option<Rc<Hooks>>,
}

impl<T, F: Future<Output = HostResult<T>>> Future for Parked<F> {
    type Output = HostResult<T>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<HostResult<T>> {
        let Some(future) = self.future.as_mut() else {
            return Poll::Ready(Err(closed_error()));
        };
        // A wait the close's last tick completed still resolves.
        let poll = future.as_mut().poll(context);
        if poll.is_pending() {
            if self.progress.is_closed() {
                self.future = None;
                self.kick = None;
                return Poll::Ready(Err(closed_error()));
            }
            self.progress.park(context);
        }
        if let Some(hooks) = self.kick.take() {
            hooks.schedule_tick();
        }
        poll
    }
}

/// A boxed binding future.
pub type HostFuture<T> = Pin<Box<dyn Future<Output = HostResult<T>>>>;

/// See [`Hooks::rejected`].
/// Told of a refused upload no wait claimed; returns whether the refusal
/// reached the application (a listener was there to take it).
pub type RejectedHook = Box<dyn Fn(&TransactionId, &Error, bool, Option<Rc<Cell<bool>>>) -> bool>;

/// A refused upload, as [`Hooks::rejection`] is told of it.
pub struct RejectionReport<'a> {
    /// The refused transaction.
    pub tx_id: &'a TransactionId,
    /// Why the authority refused it.
    pub error: &'a Error,
    /// Whether it was a serializable transaction.
    pub serializable: bool,
    /// The rows it wrote (the writer's own), once each.
    pub rows: &'a [crate::db::RejectedRow],
    /// The write's claim, if it has one: a wait the caller makes before the
    /// host delivers the report still claims it.
    pub claim: Option<Rc<Cell<bool>>>,
    /// Whether a wait already reported the refusal to its caller: the
    /// host passes it only to listeners that asked for handled refusals.
    pub handled: bool,
}

/// See [`Hooks::rejection`]. Returns whether the refusal reached the
/// application (a listener was there to take it); a handled one already
/// did, whatever it returns.
pub type RejectionHook = Box<dyn Fn(&RejectionReport<'_>) -> bool>;

/// Hooks a host gives the database it binds.
#[derive(Default)]
pub struct Hooks {
    /// Waits on sync progress.
    pub progress: Progress,
    /// Asks the host for a tick: there is sync work to send or apply.
    pub schedule_tick: RefCell<Option<Box<dyn Fn()>>>,
    /// Asks the host to tick after this many milliseconds: work comes due
    /// then (a pending deadline, or a creator index step retried after a
    /// failure). A host without it does that work at its next tick.
    pub schedule_tick_after: RefCell<Option<Box<dyn Fn(u64)>>>,
    /// Told of an upload the authority refused that no wait claimed yet,
    /// whether it was a serializable transaction, and the write's claim
    /// if it has one: a wait the caller makes before the host delivers the
    /// report (the task that wrote it ends) still claims it.
    pub rejected: RefCell<Option<RejectedHook>>,
    /// Told of every upload the authority refused, with the rows it wrote,
    /// including ones a wait already reported (`handled`). When set, it is
    /// told instead of [`Hooks::rejected`].
    pub rejection: RefCell<Option<RejectionHook>>,
    /// Each uploaded write's claim, by commit seq: a wait sets it, and a
    /// dropped receipt leaves no one to claim it.
    claims: RefCell<BTreeMap<u64, Weak<Cell<bool>>>>,
    /// The claim count after the last sweep of dropped receipts.
    swept: Cell<usize>,
}

impl Hooks {
    /// Ask the host for a tick.
    fn schedule_tick(&self) {
        if let Some(schedule) = self.schedule_tick.borrow().as_ref() {
            schedule();
        }
    }

    /// Ask the host for a tick after `ms` milliseconds.
    fn schedule_tick_after(&self, ms: u64) {
        if let Some(schedule) = self.schedule_tick_after.borrow().as_ref() {
            schedule(ms);
        }
    }

    /// After a local write: subscriptions have new events, and the write
    /// has to go upstream.
    fn after_write(&self) {
        self.progress.wake_all();
        self.schedule_tick();
    }

    /// Follow `write`'s fate: if the authority refuses it before a wait
    /// sets `claimed`, [`Hooks::rejected`] is told.
    pub fn track(&self, write: &Write, claimed: &Rc<Cell<bool>>) {
        if write.rejected.is_some() {
            return;
        }
        let mut claims = self.claims.borrow_mut();
        claims.insert(write.seq, Rc::downgrade(claimed));
        if claims.len() > 2 * self.swept.get().max(64) {
            claims.retain(|_, claim| claim.strong_count() > 0);
            self.swept.set(claims.len());
        }
    }

    /// Tell [`Hooks::rejected`] of each refused upload no wait claimed.
    /// A relayed session's refused commit is reported under its own id.
    /// Returns the seqs of `node`'s own refusals that reached the
    /// application, through a wait or the hook.
    fn report(&self, node: NodeUuid, rejections: Vec<crate::db::UpstreamRejection>) -> Vec<u64> {
        let mut delivered = Vec::new();
        for rejection in rejections {
            let (seq, error) = (rejection.seq, &rejection.error);
            let writer = NodeUuid::from_bytes(rejection.writer);
            let claim = (writer == node)
                .then(|| self.claims.borrow_mut().remove(&seq))
                .flatten()
                .and_then(|claim| claim.upgrade());
            let handled = claim.as_ref().is_some_and(|claim| claim.get());
            let reached = if let Some(hook) = self.rejection.borrow().as_ref() {
                let tx_id = TransactionId::from_committed_tx(TxId::new(TxTime(seq), writer));
                let told = hook(&RejectionReport {
                    tx_id: &tx_id,
                    error,
                    serializable: rejection.serializable,
                    rows: &rejection.rows,
                    claim,
                    handled,
                });
                handled || told
            } else if handled {
                true
            } else if let Some(rejected) = self.rejected.borrow().as_ref() {
                let tx_id = TransactionId::from_committed_tx(TxId::new(TxTime(seq), writer));
                rejected(&tx_id, error, rejection.serializable, claim)
            } else {
                false
            };
            if reached && writer == node {
                delivered.push(seq);
            }
        }
        delivered
    }
}

/// Whether a wait for `write` at `tier` claims reporting the write's
/// rejection as it starts: when the wait will report the rejection itself.
/// It does for a write already refused here, and at `global`, which waits
/// for the authority's verdict. One at `none` or `local` resolves once the
/// write is committed here, so a refusal that arrives later (after an
/// offline write reconnects) still goes to the mutation-error listener.
fn wait_claims_rejection(write: &Write, tier: &str) -> bool {
    write.rejected.is_some()
        || matches!(
            crate::binding_args::durability_tier(tier),
            Ok(DurabilityTier::Global)
        )
}

/// A wait's `fate` that claims the write's rejection when it reports one
/// itself: a non-durable replica's `local` wait, still open when the
/// refusal arrives (one a relay answers), fails with it, so the listener is not told a second time.
fn claiming(fate: HostFuture<()>, claimed: Rc<Cell<bool>>) -> HostFuture<()> {
    Box::pin(async move {
        let result = fate.await;
        if result.is_err() {
            claimed.set(true);
        }
        result
    })
}

/// The public `kind` of a transaction in a mutation-error event.
pub fn transaction_kind(serializable: bool) -> &'static str {
    if serializable {
        "serializable"
    } else {
        "mergeable"
    }
}

/// The public code and reason of a mutation-error event for `error`; an
/// `upstream` one is the authority's refusal of an upload.
pub fn mutation_error_parts(error: &Error, upstream: bool) -> (&'static str, String) {
    match (error.is_authorization_denied(), upstream) {
        (true, true) => (
            "permission_denied",
            "Write rejected by server authorization".to_owned(),
        ),
        (true, false) => ("permission_denied", error.message.clone()),
        // The write may be in place: an app must not blindly make it again.
        (false, _) if error.reason == Some(crate::options::Reason::OutcomeUnknown) => (
            crate::options::Reason::OutcomeUnknown.as_str(),
            error.message.clone(),
        ),
        (false, _) => (error.code.as_str(), error.message.clone()),
    }
}

/// What a policy refusal tells its writer beyond `reason`: the denial's
/// own text, without its `authorization_denied: ` lead. The core keeps
/// that text within what the writer may know (the table its write names,
/// the operation and the check that refused it; see `db::denied`), so it
/// may reach the writer whoever decided it. `None` for any other error.
pub fn mutation_error_detail(error: &Error) -> Option<String> {
    error.is_authorization_denied().then(|| {
        let lead = format!("{}: ", crate::db::AUTHORIZATION_DENIED);
        error
            .message
            .strip_prefix(&lead)
            .unwrap_or(&error.message)
            .to_owned()
    })
}

// ---- writes ---------------------------------------------------------------------------

#[derive(Serialize)]
struct WriteResultPayload {
    row_id: RowUuid,
    tx_id: TxId,
}

/// The id a binding's write carries for local commit `seq` of `node`.
fn transfer_tx_id(node: NodeUuid, seq: u64) -> String {
    TransactionId::from_committed_tx(TxId::new(TxTime(seq), node)).to_string()
}

/// One transfer as a binding reports it: `{"direction": "upload", txId,
/// totalBytes, doneBytes, state}` with the id the binding's writes carry,
/// or `{"direction": "download", table, id, column, ...}` for a watched
/// value ([`Binding::watch_download`]), `id` the row's uuid.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "direction", rename_all = "camelCase")]
pub enum HostTransfer {
    #[serde(rename_all = "camelCase")]
    Upload {
        tx_id: String,
        #[serde(flatten)]
        progress: crate::db::TransferProgress,
    },
    #[serde(rename_all = "camelCase")]
    Download {
        table: String,
        id: String,
        column: String,
        #[serde(flatten)]
        progress: crate::db::TransferProgress,
    },
}

impl HostTransfer {
    fn of(node: NodeUuid, transfer: &crate::db::Transfer) -> Self {
        let progress = transfer.progress;
        match &transfer.of {
            crate::db::TransferOf::Upload { tx } => Self::Upload {
                tx_id: transfer_tx_id(node, *tx),
                progress,
            },
            crate::db::TransferOf::Download { table, row, column } => Self::Download {
                table: table.clone(),
                id: row.0.to_string(),
                column: column.clone(),
                progress,
            },
        }
    }
}

/// A committed write as a binding returns it.
#[derive(Clone, Debug)]
pub struct Write {
    node: NodeUuid,
    /// postcard `{ row_id, tx_id }`.
    pub payload: Vec<u8>,
    /// The written row (zero for a transaction commit).
    pub row_id: RowUuid,
    /// The committing transaction.
    pub tx_id: TransactionId,
    /// The local commit seq, for [`Binding::wait_for`].
    pub seq: u64,
    /// Why the write was refused when it applied, if it was: its waits
    /// fail with this, and nothing was committed.
    pub rejected: Option<Error>,
    /// Whether the write commits a serializable transaction.
    pub serializable: bool,
}

// ---- the binding ------------------------------------------------------------------

/// An open database (or one of its schema views) and its host hooks.
pub struct Binding<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    /// The database.
    pub db: Rc<Db<Driver>>,
    /// The host's hooks.
    pub hooks: Rc<Hooks>,
    node: NodeUuid,
    author: AuthorSubject,
    trusted_backend: bool,
    /// Open transactions a staged write was refused in for its row's
    /// state: the transaction's commit reports the first such refusal.
    refused: Rc<RefCell<BTreeMap<OpenTransactionId, Error>>>,
    /// Open transactions bound to an identity: their writes are its, and
    /// their reads run as it.
    bound: Rc<RefCell<BTreeMap<OpenTransactionId, WriteIdentity>>>,
    /// Device accounts a backend admitted (see
    /// [`Binding::admit_device_account_session`]), by canonical author.
    admitted: Rc<RefCell<BTreeMap<String, SelfSignedProof>>>,
    /// Whether the next tick reports the retry store's refusals again.
    requeue: Rc<Cell<bool>>,
    /// What a read that waits for the server runs through: the encryption
    /// runtime's, once registered ([`Binding::set_waiting_reader`]).
    waiting: Rc<RefCell<Option<Rc<dyn crate::db::WaitingReader>>>>,
    /// A schema view ([`Binding::register_schema`]): it shares its owner's
    /// hooks, and closing it leaves the owner's waits parked.
    view: bool,
}

impl<Driver: SqlConnection + Send> Clone for Binding<Driver> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            hooks: self.hooks.clone(),
            node: self.node,
            author: self.author,
            trusted_backend: self.trusted_backend,
            refused: self.refused.clone(),
            bound: self.bound.clone(),
            admitted: self.admitted.clone(),
            requeue: self.requeue.clone(),
            waiting: self.waiting.clone(),
            view: self.view,
        }
    }
}
/// A Jazz self-signed proof of a device account.
#[derive(Clone)]
struct SelfSignedProof {
    token: String,
    app_id: String,
    /// The namespace the account was founded in, when not `app_id`.
    founding: Option<String>,
    /// The account's published composite key, for a composite token.
    published_key: Option<Vec<u8>>,
    /// The proof's `exp` (Unix seconds), once verified: admission lapses then.
    expires_at: u64,
}

impl<Driver: SqlConnection + Send> Binding<Driver> {
    /// Bind `db`, opened as `identity`.
    /// Unless `db` is the authority, it is a replica from the start: what
    /// it writes before its upstream connects is uploaded once it does.
    /// Fails if the store cannot record that (see [`Db::become_replica`]).
    pub async fn new(
        db: Db<Driver>,
        identity: DbIdentity,
        trusted_backend: bool,
    ) -> Result<Self, Error> {
        if !db.is_authority() {
            db.become_replica().await?;
        }
        db.track_upstream_rejections();
        let hooks = Rc::<Hooks>::default();
        let wakes = Rc::downgrade(&hooks);
        db.set_wake_hook(Box::new(move |at| {
            let Some(hooks) = wakes.upgrade() else {
                return;
            };
            if let Some(at) = at {
                if let Some(schedule) = hooks.schedule_tick_after.borrow().as_ref() {
                    let delay = at.saturating_duration_since(web_time::Instant::now());
                    let ms =
                        u64::try_from(delay.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX);
                    schedule(ms);
                }
            } else {
                hooks.schedule_tick();
            }
        }));
        Ok(Self {
            db: Rc::new(db),
            hooks,
            node: identity.node,
            author: identity.author,
            trusted_backend,
            refused: Rc::default(),
            bound: Rc::default(),
            admitted: Rc::default(),
            requeue: Rc::new(Cell::new(true)),
            waiting: Rc::default(),
            view: false,
        })
    }

    /// Run the reads that wait for the server (a `Remote` read, a first
    /// load that waits for it, and such a subscription's opening) through
    /// `reader`, the encryption runtime's: it establishes what a read left
    /// out within the read's deadline before the read answers. `None`
    /// removes it. Every other read is untouched.
    pub fn set_waiting_reader(&self, reader: Option<Rc<dyn crate::db::WaitingReader>>) {
        *self.waiting.borrow_mut() = reader;
    }

    /// The waiting reader for a read with `opts`, and the read's deadline,
    /// when it waits for the server and one is registered.
    fn waiting_reader(
        &self,
        opts: &ReadOpts,
    ) -> Option<(Rc<dyn crate::db::WaitingReader>, Option<web_time::Instant>)> {
        let deadline = opts.waiting_deadline()?;
        Some((self.waiting.borrow().clone()?, deadline))
    }

    /// `future`, parked on this binding's progress, asking for a tick
    /// after its first poll (it may have queued a request upstream).
    fn parked<T, F: Future<Output = HostResult<T>>>(&self, future: F) -> Parked<F> {
        Parked {
            kick: Some(Rc::clone(&self.hooks)),
            ..self.hooks.progress.parked(future)
        }
    }

    /// Let this backend runtime write and read as the device account
    /// `claimed_author`, proven by `token`. Raw author bytes never name a
    /// Jazz-reserved identity otherwise. The admission covers this runtime
    /// and its schema views; the proof is checked again at every use, so an
    /// expired one stops admitting.
    pub fn admit_device_account_session(
        &self,
        token: &str,
        app_id: &str,
        claimed_author: &str,
    ) -> HostResult<()> {
        self.admit_founded_device_account_session(token, app_id, None, claimed_author)
    }

    /// [`Self::admit_device_account_session`] for a device account founded
    /// in `founding`, when that is not the proof's audience `app_id` (see
    /// [`OpenAs::SelfSigned`]).
    pub fn admit_founded_device_account_session(
        &self,
        token: &str,
        app_id: &str,
        founding: Option<&str>,
        claimed_author: &str,
    ) -> HostResult<()> {
        self.admit_founded_device_account_session_with_key(
            token,
            app_id,
            founding,
            claimed_author,
            None,
        )
    }

    /// [`Self::admit_founded_device_account_session`] for a composite sign-in
    /// token too, checked against `published_key`: the account's published
    /// composite key, which the backend fetched from the core.
    pub fn admit_founded_device_account_session_with_key(
        &self,
        token: &str,
        app_id: &str,
        founding: Option<&str>,
        claimed_author: &str,
        published_key: Option<&[u8]>,
    ) -> HostResult<()> {
        self.require_trusted_backend()?;
        let mut proof = SelfSignedProof {
            token: token.to_owned(),
            app_id: app_id.to_owned(),
            founding: founding.map(str::to_owned),
            published_key: published_key.map(<[u8]>::to_vec),
            expires_at: 0,
        };
        (_, proof.expires_at) = verify_device_account(&proof, claimed_author)?;
        let now = now_seconds()?;
        let mut admitted = self.admitted.borrow_mut();
        // An expired proof admits no one any more: drop those, so the map
        // holds only the accounts admitted within a proof's lifetime.
        admitted.retain(|_, admitted| admitted.expires_at > now);
        // A Db an earlier request opened may still write as this account:
        // keep whichever proof admits it longer.
        match admitted.get(claimed_author) {
            Some(held) if held.expires_at >= proof.expires_at => {}
            _ => {
                admitted.insert(claimed_author.to_owned(), proof);
            }
        }
        Ok(())
    }

    /// How many device accounts this backend holds an unexpired-at-
    /// admission proof for: only tests read it, to see the map stay bounded.
    #[cfg(any(test, feature = "testing"))]
    pub fn admitted_device_accounts(&self) -> usize {
        self.admitted.borrow().len()
    }

    /// The subject `bytes` (canonical author JSON) names: an ordinary
    /// author, or a device account this backend admitted.
    /// The session `bytes` names, with the claims bound to it now: a
    /// binding serves one set of claims per account.
    fn session_of(&self, bytes: &[u8]) -> HostResult<WriteIdentity> {
        Ok(self.db.session_as_bound(self.author_of(bytes)?))
    }

    fn author_of(&self, bytes: &[u8]) -> HostResult<AuthorSubject> {
        match author(bytes) {
            Ok(author) => Ok(author),
            Err(error) => {
                let admitted = std::str::from_utf8(bytes).ok().and_then(|canonical| {
                    Some((canonical, self.admitted.borrow().get(canonical)?.clone()))
                });
                match admitted {
                    Some((canonical, proof)) => {
                        verify_device_account(&proof, canonical).map(|(author, _)| author)
                    }
                    None => Err(error),
                }
            }
        }
    }

    /// The author this database writes as.
    pub fn author(&self) -> AuthorSubject {
        self.author
    }

    /// A typed schema view of an app that ships `migrations` (see
    /// `crate::db::Db::add_migrations`), backed by the same runtime.
    pub fn register_schema_shipping(
        &self,
        schema: &[u8],
        migrations: crate::db::Migrations,
    ) -> HostResult<Self> {
        let schema = decode_schema(schema)?;
        self.db.add_migrations(migrations);
        let view = block_on(self.db.register_schema_view(schema))?;
        Ok(Self {
            db: Rc::new(view),
            view: true,
            ..self.clone()
        })
    }

    /// Admit another build of the app into this open store beside its
    /// current schema, when the two differ only in indexes (see
    /// [`Db::admit_sibling_build`]): a browser worker does this before a
    /// tab of that build joins it.
    pub fn admit_sibling_build(
        &self,
        schema: &[u8],
        migrations: crate::db::Migrations,
    ) -> HostResult<()> {
        let schema = decode_schema(schema)?;
        block_on(self.db.admit_sibling_build(schema, migrations))?;
        Ok(())
    }

    fn require_trusted_backend(&self) -> HostResult<()> {
        if self.trusted_backend {
            Ok(())
        } else {
            Err("backend attribution requires an explicit backend runtime".into())
        }
    }

    /// Attributed writes are a privilege-escalation surface: their author is
    /// provenance while admission stays SYSTEM, so only backends make them.
    fn checked(&self, identity: WriteIdentity) -> HostResult<WriteIdentity> {
        if matches!(identity, WriteIdentity::Attribution(_)) {
            self.require_trusted_backend()?;
        }
        Ok(identity)
    }

    /// The author a read runs as: the given one, SYSTEM for a backend, or
    /// the database's own.
    fn read_author(&self, author: Option<&[u8]>) -> HostResult<Option<AuthorSubject>> {
        match author {
            Some(bytes) => Ok(Some(self.author_of(bytes)?)),
            None if self.trusted_backend => Ok(Some(AuthorSubject::SYSTEM)),
            None => Ok(None),
        }
    }

    /// A write's receipt. A refusal decided by the row's stored state (see
    /// [`Error::is_apply_time_rejection`]) is an apply-time rejection:
    /// the call returns a receipt for a rejected transaction, and the
    /// host reports it through the write's waits.
    fn write(&self, write: Result<WriteHandle, Error>) -> HostResult<Write> {
        let write = match write {
            Err(error) if error.is_apply_time_rejection() => return self.rejected(error, false),
            write => write?,
        };
        self.hooks.after_write();
        self.receipt(write.row_uuid(), write.mergeable_tx_id())
    }

    fn rejected(&self, error: Error, serializable: bool) -> HostResult<Write> {
        // Rejected transactions take ids from the top of this node's range,
        // which commits (counted from the bottom) never reach.
        static REJECTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = REJECTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut write = self.receipt(RowUuid::from_bytes([0; 16]), u64::MAX - n)?;
        write.rejected = Some(error);
        write.serializable = serializable;
        Ok(write)
    }

    fn receipt(&self, row_id: RowUuid, seq: u64) -> HostResult<Write> {
        let tx_id = TxId::new(TxTime(seq), self.node);
        Ok(Write {
            node: self.node,
            payload: postcard::to_allocvec(&WriteResultPayload { row_id, tx_id })
                .map_err(|error| HostError::Argument(error.to_string()))?,
            row_id,
            tx_id: TransactionId::from_committed_tx(tx_id),
            seq,
            rejected: None,
            serializable: false,
        })
    }

    /// Insert `cells` (binding-codec bytes).
    pub fn insert<O: HostObject>(
        &self,
        table: &str,
        cells: &[u8],
        options: &O,
    ) -> HostResult<Write> {
        let cells = decode_cells(cells)?;
        let mut options = insert_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.checked(options.identity)?;
        self.write(block_on(self.db.insert(table, cells, options)))
    }

    /// Update `row` with `patch`.
    pub fn update<O: HostObject>(
        &self,
        table: &str,
        row: &[u8],
        patch: &[u8],
        options: &O,
    ) -> HostResult<Write> {
        let row = row_uuid(row)?;
        let patch = decode_cells(patch)?;
        let mut options = update_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.checked(options.identity)?;
        self.write(block_on(self.db.update(table, row, patch, options)))
    }

    /// Partial large-value updates together with an ordinary patch.
    pub fn update_large_values(
        &self,
        table: &str,
        row: &[u8],
        patch: &[u8],
        mutations: Vec<LargeValueUpdate>,
        updated_at_ms: Option<f64>,
    ) -> HostResult<Write> {
        let row = row_uuid(row)?;
        let patch = decode_cells(patch)?;
        let options = UpdateOptions {
            updated_at_ms: updated_at_ms
                .map(|value| checked_u64(value, "updatedAtMs"))
                .transpose()?,
            ..Default::default()
        };
        self.write(block_on(self.db.update_with_large_value_mutations(
            table, row, patch, mutations, options,
        )))
    }

    /// [`Self::update_large_values`] with `{ head?, base?, updatedAtMs? }`:
    /// through a branch view, the edits apply to the value the view shows
    /// and copy an inherited row into the head (SPEC 11 §11.4). The write
    /// is the binding's own, as [`Self::update_large_values`]'s is.
    pub fn update_large_values_with_options<O: HostObject>(
        &self,
        table: &str,
        row: &[u8],
        patch: &[u8],
        mutations: Vec<LargeValueUpdate>,
        options: &O,
    ) -> HostResult<Write> {
        let row = row_uuid(row)?;
        let patch = decode_cells(patch)?;
        let options = large_value_update_options(options)?;
        self.write(block_on(self.db.update_with_large_value_mutations(
            table, row, patch, mutations, options,
        )))
    }

    /// Insert or update `row`.
    pub fn upsert<O: HostObject>(
        &self,
        table: &str,
        row: &[u8],
        cells: &[u8],
        options: &O,
    ) -> HostResult<Write> {
        // The removed `branch` option is refused before any payload is read,
        // so a malformed row cannot mask it.
        let mut options = upsert_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        let row = row_uuid(row)?;
        let cells = decode_cells(cells)?;
        options.identity = self.checked(options.identity)?;
        self.write(block_on(self.db.upsert(table, row, cells, options)))
    }

    /// Delete `row`.
    pub fn delete<O: HostObject>(&self, table: &str, row: &[u8], options: &O) -> HostResult<Write> {
        let row = row_uuid(row)?;
        let mut options = delete_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.checked(options.identity)?;
        self.write(block_on(self.db.delete(table, row, options)))
    }

    /// Undelete `row`, with `cells` or (`None`) the values it was deleted with.
    pub fn restore<O: HostObject>(
        &self,
        table: &str,
        row: &[u8],
        cells: Option<&[u8]>,
        options: &O,
    ) -> HostResult<Write> {
        let row = row_uuid(row)?;
        let cells = cells.map(decode_cells).transpose()?;
        let mut options = restore_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.checked(options.identity)?;
        self.write(block_on(self.db.restore(table, row, cells, options)))
    }

    // ---- transactions ----

    /// Begin one owner-wide transaction, bound to the session `author` or
    /// the backend `attribution` if one is given: its writes are that
    /// identity's, and its reads run as it.
    pub fn begin_transaction(
        &self,
        id: &str,
        kind: &str,
        author: Option<&[u8]>,
        attribution: Option<&[u8]>,
    ) -> HostResult<()> {
        let id = open_transaction(id)?;
        if author.is_some() && attribution.is_some() {
            return Err("transaction identity cannot contain both author and attribution".into());
        }
        let identity = match (author, attribution) {
            (Some(author), _) => self.db.session_as_bound(self.author_of(author)?),
            (_, Some(attribution)) => {
                self.checked(WriteIdentity::Attribution(self.author_of(attribution)?))?
            }
            (None, None) => WriteIdentity::Database,
        };
        match TransactionKind::parse(kind)? {
            TransactionKind::Mergeable => block_on(self.db.begin_mergeable(id))?,
            TransactionKind::Serializable => block_on(self.db.begin_serializable(id))?,
        }
        if identity != WriteIdentity::Database {
            self.bound.borrow_mut().insert(id, identity);
        }
        Ok(())
    }

    /// Commit an owner-wide transaction (`kind` defaults to mergeable).
    pub fn commit_transaction(&self, id: &str, kind: Option<&str>) -> HostResult<Write> {
        let id = open_transaction(id)?;
        self.bound.borrow_mut().remove(&id);
        let kind = TransactionKind::parse(kind.unwrap_or("mergeable"))?;
        let serializable = matches!(kind, TransactionKind::Serializable);
        if let Some(error) = self.refused.borrow_mut().remove(&id) {
            self.db.abandon_transaction_handle(id)?;
            return self.rejected(error, serializable);
        }
        let receipt = match kind {
            TransactionKind::Mergeable => block_on(self.db.commit_mergeable_handle(id)),
            TransactionKind::Serializable => block_on(self.db.commit_serializable_handle(id)),
        };
        // A conflict is the commit's outcome, reported through its receipt
        // as the authority's verdict on a replica's commit is.
        let receipt = match receipt {
            Err(error) if error.code == ErrorCode::TransactionConflict => {
                return self.rejected(error, serializable);
            }
            receipt => receipt?,
        };
        self.hooks.after_write();
        let mut write = self.receipt(RowUuid::from_bytes([0; 16]), receipt.0)?;
        write.serializable = serializable;
        Ok(write)
    }

    /// Roll back an open transaction.
    pub fn rollback_transaction(&self, id: &str) -> HostResult<()> {
        let id = open_transaction(id)?;
        self.refused.borrow_mut().remove(&id);
        self.bound.borrow_mut().remove(&id);
        Ok(self.db.abandon_transaction_handle(id)?)
    }

    /// The identity a write staged in transaction `id` runs as: the one the
    /// transaction is bound to, if any, which the write may only repeat.
    fn staged_identity(
        &self,
        id: OpenTransactionId,
        identity: WriteIdentity,
    ) -> HostResult<WriteIdentity> {
        let identity = self.checked(identity)?;
        match self.bound.borrow().get(&id) {
            None => Ok(identity),
            // A session names its author; the transaction keeps the claims
            // it was bound with.
            Some(bound)
                if identity == WriteIdentity::Database
                    || identity == *bound
                    || matches!(
                        (&identity, bound),
                        (WriteIdentity::Session(named, _), WriteIdentity::Session(held, _))
                            if named == held
                    ) =>
            {
                Ok(bound.clone())
            }
            Some(_) => Err(HostError::Argument(
                "a staged write's identity must match its open transaction's bound identity".into(),
            )),
        }
    }

    /// The author a read in open transaction `id` runs as: the session the
    /// transaction is bound to, which an explicit author may only repeat.
    fn transaction_reader(
        &self,
        id: OpenTransactionId,
        author: Option<&[u8]>,
    ) -> HostResult<Option<AuthorSubject>> {
        let bound = match self.bound.borrow().get(&id) {
            Some(WriteIdentity::Session(bound, _)) => *bound,
            _ => return Ok(None),
        };
        match author.map(|bytes| self.author_of(bytes)).transpose()? {
            Some(author) if author != bound => Err(HostError::Argument(
                "the open transaction identity does not match the transaction's bound identity"
                    .into(),
            )),
            _ => Ok(Some(bound)),
        }
    }

    /// A staged write's outcome. Like a direct write's (see
    /// [`Self::write`]), a refusal decided by the row's stored state is not
    /// the call's error: the transaction stays open and its commit is
    /// rejected with the first such refusal. So is a serializable write's
    /// conflict with a row that moved past its snapshot.
    fn staged(&self, id: OpenTransactionId, staged: Result<WriteHandle, Error>) -> HostResult<()> {
        match staged {
            Err(error)
                if error.is_apply_time_rejection()
                    || error.code == ErrorCode::TransactionConflict =>
            {
                self.refused.borrow_mut().entry(id).or_insert(error);
                Ok(())
            }
            staged => staged.map(drop).map_err(Into::into),
        }
    }

    /// Stage an insert; returns the row id.
    pub fn insert_in_transaction<O: HostObject>(
        &self,
        id: &str,
        table: &str,
        cells: &[u8],
        options: &O,
    ) -> HostResult<RowUuid> {
        let id = open_transaction(id)?;
        let cells = decode_cells(cells)?;
        let mut options = insert_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.staged_identity(id, options.identity)?;
        let row = *options.row_id.get_or_insert_with(|| self.db.next_row_id());
        let staged = block_on(self.db.tx_ref(id).insert(table, cells, options));
        self.staged(id, staged)?;
        Ok(row)
    }

    /// Stage an update.
    pub fn update_in_transaction<O: HostObject>(
        &self,
        id: &str,
        table: &str,
        row: &[u8],
        patch: &[u8],
        options: &O,
    ) -> HostResult<()> {
        let id = open_transaction(id)?;
        let row = row_uuid(row)?;
        let patch = decode_cells(patch)?;
        let mut options = update_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.staged_identity(id, options.identity)?;
        let staged = block_on(self.db.tx_ref(id).update(table, row, patch, options));
        self.staged(id, staged)
    }

    /// Stage an upsert.
    pub fn upsert_in_transaction<O: HostObject>(
        &self,
        id: &str,
        table: &str,
        row: &[u8],
        cells: &[u8],
        options: &O,
    ) -> HostResult<()> {
        let mut options = upsert_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        let id = open_transaction(id)?;
        options.identity = self.staged_identity(id, options.identity)?;
        let row = row_uuid(row)?;
        let cells = decode_cells(cells)?;
        let staged = block_on(self.db.tx_ref(id).upsert(table, row, cells, options));
        self.staged(id, staged)
    }

    /// Stage a delete.
    pub fn delete_in_transaction<O: HostObject>(
        &self,
        id: &str,
        table: &str,
        row: &[u8],
        options: &O,
    ) -> HostResult<()> {
        let id = open_transaction(id)?;
        let row = row_uuid(row)?;
        let mut options = delete_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.staged_identity(id, options.identity)?;
        let staged = block_on(self.db.tx_ref(id).delete(table, row, options));
        self.staged(id, staged)
    }

    /// Stage partial large-value updates; they read the row with the
    /// transaction's earlier writes applied.
    pub fn update_large_values_in_transaction(
        &self,
        id: &str,
        table: &str,
        row: &[u8],
        patch: &[u8],
        mutations: Vec<LargeValueUpdate>,
        updated_at_ms: Option<f64>,
    ) -> HostResult<()> {
        let id = open_transaction(id)?;
        let row = row_uuid(row)?;
        let patch = decode_cells(patch)?;
        let options = UpdateOptions {
            updated_at_ms: updated_at_ms
                .map(|value| checked_u64(value, "updatedAtMs"))
                .transpose()?,
            identity: self.staged_identity(id, WriteIdentity::Database)?,
            ..Default::default()
        };
        let staged = block_on(
            self.db
                .tx_ref(id)
                .update_with_large_value_mutations(table, row, patch, mutations, options),
        );
        self.staged(id, staged)
    }

    /// [`Self::update_large_values_in_transaction`] with
    /// `{ head?, base?, updatedAtMs? }` (see
    /// [`Self::update_large_values_with_options`]).
    #[allow(clippy::too_many_arguments)]
    pub fn update_large_values_in_transaction_with_options<O: HostObject>(
        &self,
        id: &str,
        table: &str,
        row: &[u8],
        patch: &[u8],
        mutations: Vec<LargeValueUpdate>,
        options: &O,
    ) -> HostResult<()> {
        let id = open_transaction(id)?;
        let row = row_uuid(row)?;
        let patch = decode_cells(patch)?;
        let options = UpdateOptions {
            identity: self.staged_identity(id, WriteIdentity::Database)?,
            ..large_value_update_options(options)?
        };
        let staged = block_on(
            self.db
                .tx_ref(id)
                .update_with_large_value_mutations(table, row, patch, mutations, options),
        );
        self.staged(id, staged)
    }

    /// Stage an undelete of `row` with `cells`.
    pub fn restore_in_transaction<O: HostObject>(
        &self,
        id: &str,
        table: &str,
        row: &[u8],
        cells: Option<&[u8]>,
        options: &O,
    ) -> HostResult<()> {
        let id = open_transaction(id)?;
        let row = row_uuid(row)?;
        let cells = cells.map(decode_cells).transpose()?;
        let mut options = restore_options_as(options, &|bytes| self.author_of(bytes), &|bytes| {
            self.session_of(bytes)
        })?;
        options.identity = self.staged_identity(id, options.identity)?;
        let staged = block_on(self.db.tx_ref(id).restore(table, row, cells, options));
        self.staged(id, staged)
    }

    // ---- reads ----

    /// The catalogue identity of table `table` (see
    /// [`crate::db::Db::table_identity`]) as lowercase hyphenated UUID
    /// text, which generated code writes into a member row's `scopeId`.
    /// Fails with code `NotObserved` until the authority's catalogue with
    /// this schema version is mirrored, and with an argument error for a
    /// table the schema doesn't have.
    pub fn table_identity(&self, table: &str) -> HostResult<String> {
        match block_on(self.db.table_identity(table))? {
            Some(identity) => Ok(identity.0.to_string()),
            None => Err(HostError::Argument(format!("no table {table}"))),
        }
    }

    /// The row as stored, deleted or not: the write-merge bridge's exact
    /// local state. Not a query; write authorization stays at the mutation.
    pub fn local_current_row(&self, table: &str, row: &[u8]) -> HostResult<Vec<u8>> {
        let row = row_uuid(row)?;
        let query = Query::from(table).filter(jazz_model::query::eq(
            jazz_model::query::col("id"),
            jazz_model::query::lit(Value::Uuid(row.0)),
        ));
        let prepared = self.db.prepare_query(&query)?;
        let mut opts = ReadOpts::for_read_tier(ReadTier::LocalOnly);
        opts.read_view.include_deleted = true;
        // The row a mutation is built on: strict (protocol §4.4).
        let rows = block_on(self.db.all_strict(&prepared, opts))?;
        Ok(crate::binding_codec::encode_rows(&rows)?)
    }

    /// A one-shot read of a postcard query, as binding-codec rows (or a
    /// relation snapshot). `claims` apply only with an explicit `author`.
    pub fn all<O: HostObject>(
        &self,
        query: Vec<u8>,
        opts: &O,
        open_transaction_id: Option<&str>,
        author: Option<&[u8]>,
        claims: Option<serde_json::Value>,
    ) -> HostResult<HostFuture<Vec<u8>>> {
        let read = self.all_reporting(query, opts, open_transaction_id, author, claims)?;
        Ok(Box::pin(async move { Ok(read.await?.0) }))
    }

    /// [`Binding::all`], with the rows the read left out because the
    /// client's encryption hooks could not open them
    /// ([`Db::all_serialized_query_reporting`]).
    pub fn all_reporting<O: HostObject>(
        &self,
        query: Vec<u8>,
        opts: &O,
        open_transaction_id: Option<&str>,
        author: Option<&[u8]>,
        claims: Option<serde_json::Value>,
    ) -> HostResult<HostFuture<(Vec<u8>, Vec<UnreadableRow>, Option<u64>)>> {
        let opts = read_opts(opts)?;
        let open_tx = open_transaction_id.map(open_transaction).transpose()?;
        // A transaction bound to a session reads as it.
        let bound = match open_tx {
            Some(id) => self.transaction_reader(id, author)?,
            None => None,
        };
        let explicit = author.is_some() || bound.is_some();
        let author = match bound {
            Some(bound) => Some(bound),
            None => self.read_author(author)?,
        };
        let admission = match (explicit, author) {
            (true, Some(author)) => Some((
                author,
                self::claims(author, claims.unwrap_or(serde_json::Value::Null))?,
            )),
            _ => None,
        };
        let db = self.db.clone();
        // A Remote read must be covered by the server; its budget runs
        // from its first wait, and restarts as the commits ahead of it
        // settle.
        // The one more run after a waiting reader's wait has a budget of its
        // own: the wait between the runs is not a wait for coverage.
        let require_coverage = opts.tier == crate::db::ReadTier::Remote;
        let budget = || {
            CoverageBudget::new(
                db.clone(),
                REMOTE_READ_COVERAGE_BUDGET,
                web_time::Instant::now,
            )
        };
        let (first, again) = (budget(), budget());
        let expired = move || first.spent();
        let expired_again = move || again.spent();
        let hooks = Rc::clone(&self.hooks);
        // A read that waits for the server runs through the waiting reader
        // (not one in a transaction, which is strict and answers at once).
        let waiting = open_tx
            .is_none()
            .then(|| self.waiting_reader(&opts))
            .flatten();
        // The position a read of the past was answered at, by its last run.
        let answered = Rc::new(Cell::new(None));
        Ok(Box::pin(self.parked(async move {
            let coverage: Option<&dyn Fn() -> bool> = require_coverage.then_some(&expired);
            let coverage_again: Option<&dyn Fn() -> bool> =
                require_coverage.then_some(&expired_again);
            let run = |again: bool| {
                let mut opts = opts.clone();
                // Run once more after a wait: a first load waits for the
                // server only for what is left of its deadline.
                if again
                    && let Some((_, Some(deadline))) = &waiting
                    && let FirstLoad::WaitForRemote { timeout_ms } = &mut opts.first_load
                {
                    let left = deadline.saturating_duration_since(web_time::Instant::now());
                    *timeout_ms = u64::try_from(left.as_millis()).unwrap_or(u64::MAX);
                }
                let read = db.all_serialized_query_answered(
                    &query,
                    opts,
                    open_tx,
                    admission.clone(),
                    if again { coverage_again } else { coverage },
                );
                let answered = Rc::clone(&answered);
                Box::pin(async move {
                    let (result, unreadable, at) = read.await?;
                    answered.set(at);
                    Ok((result, unreadable))
                }) as futures::future::LocalBoxFuture<'_, _>
            };
            let mut read = std::pin::pin!(async {
                match &waiting {
                    Some((reader, deadline)) => reader.read(*deadline, &run).await,
                    None => run(false).await,
                }
            });
            // A row whose large values are missing records their chunks for
            // the next send, and a serializable read asks its next remote
            // read from here once the last one is answered; ask for the tick
            // that sends them, or the read waits on unrelated sync traffic.
            let result = std::future::poll_fn(|context| {
                let poll = read.as_mut().poll(context);
                if poll.is_pending() && (db.owes_chunk_requests() || db.owes_requests_sent()) {
                    hooks.schedule_tick();
                }
                poll
            })
            .await?;
            let (result, unreadable) = result;
            let bytes = match result {
                SerializedReadResult::Rows(rows) => crate::binding_codec::encode_rows(&rows),
                SerializedReadResult::Relation(snapshot) => {
                    crate::binding_codec::encode_relation_snapshot(&snapshot)
                }
            }?;
            Ok((bytes, unreadable, answered.get()))
        })))
    }

    /// Subscribe to a postcard query. A remote attachment goes upstream on
    /// the next tick.
    pub fn subscribe<O: HostObject>(
        &self,
        query: &[u8],
        opts: &O,
        author: Option<&[u8]>,
        claims: Option<serde_json::Value>,
    ) -> HostResult<SubscriptionStream<Driver>> {
        let opts = read_opts(opts)?;
        let explicit = author.is_some();
        let author = self.read_author(author)?;
        let mut prepared = self.db.prepare_client_query(query)?;
        let waiting = self.waiting_reader(&opts);
        let stream = match author {
            Some(author) => {
                if explicit {
                    let claims = self::claims(author, claims.unwrap_or(serde_json::Value::Null))?;
                    prepared = prepared.with_identity_claims(author, claims);
                }
                block_on(self.db.subscribe_for_identity(&prepared, opts, author))
            }
            None => block_on(self.db.subscribe(&prepared, opts)),
        }?;
        // A subscription whose opening waits for the server also waits,
        // within the same deadline, for what the runtime establishes.
        let mut stream = stream;
        if let Some((reader, deadline)) = waiting {
            stream.hold_opening(reader.hold_opening(deadline));
        }
        self.hooks.schedule_tick();
        Ok(stream)
    }

    /// The stream's next event, waiting for a write or tick when there is
    /// none.
    pub fn next_event<'a>(
        &'a self,
        stream: &'a mut SubscriptionStream<Driver>,
    ) -> NextEvent<'a, Driver> {
        NextEvent {
            stream,
            progress: &self.hooks.progress,
        }
    }

    /// Bind correlation claims to this client's own identity.
    pub async fn set_session_claims(&self, claims: serde_json::Value) -> HostResult<()> {
        let claims = self::claims(self.author, claims)?;
        self.db.set_identity_claims(self.author, claims).await;
        self.hooks.progress.wake_all();
        Ok(())
    }

    /// Bind correlation claims to `author` (a served identity).
    pub async fn set_identity_claims(
        &self,
        author: &[u8],
        claims: serde_json::Value,
    ) -> HostResult<()> {
        let author = self.author_of(author)?;
        let claims = self::claims(author, claims)?;
        // Unchanged claims (a host repeats them before each write) wake
        // nobody.
        if self.db.set_identity_claims(author, claims).await {
            self.hooks.progress.wake_all();
        }
        Ok(())
    }

    // ---- advice, snapshots, durability ----

    /// Ask the authority whether `action` would be allowed; the request goes
    /// out on the next tick. Resolves to `"allowed" | "denied" | "unknown"`.
    /// Ask the authority about `action` for this database's own session,
    /// or, on a trusted backend, for `author` with its `claims`.
    pub fn request_permission_advice(
        &self,
        action: PermissionAdviceAction,
        author: Option<&[u8]>,
        claims: Option<serde_json::Value>,
    ) -> HostResult<(u64, HostFuture<&'static str>)> {
        let session = match author {
            Some(author) => {
                let author = self.author_of(author)?;
                Some((
                    author,
                    self::claims(author, claims.unwrap_or(serde_json::Value::Null))?,
                ))
            }
            None => None,
        };
        let id = self.db.request_permission_advice(action, session);
        self.hooks.after_write();
        let db = self.db.clone();
        let progress = self.hooks.progress.clone();
        let future = Box::pin(
            progress.parked(async move { Ok(advice_str(db.permission_advice(id).await)) }),
        );
        Ok((id, future))
    }

    /// The Inspector's `explain`: for each of `rows` (uuid strings) of
    /// `table`, which clauses of its read policy (the arms of its top-level
    /// `Or`) hold for `author` with `claims`. Answers the number of clauses,
    /// and for each row found its id (hyphenated) and which clauses hold.
    pub async fn explain_read_clauses(
        &self,
        table: &str,
        rows: &[String],
        author: &[u8],
        claims: Option<serde_json::Value>,
    ) -> HostResult<(usize, Vec<(String, Vec<bool>)>)> {
        let author = self.author_of(author)?;
        let claims = self::claims(author, claims.unwrap_or(serde_json::Value::Null))?;
        let rows = rows
            .iter()
            .map(|row| {
                uuid::Uuid::parse_str(row)
                    .map(|id| RowUuid::from_bytes(*id.as_bytes()))
                    .map_err(|error| HostError::Argument(format!("row id {row}: {error}")))
            })
            .collect::<HostResult<Vec<_>>>()?;
        let (clauses, found) = self
            .db
            .explain_read_clauses(table, &rows, author, claims)
            .await?;
        Ok((
            clauses,
            found
                .into_iter()
                .map(|(id, holds)| (id.0.hyphenated().to_string(), holds))
                .collect(),
        ))
    }

    /// Drop a pending advice request; it resolves `"unknown"`.
    pub fn cancel_permission_advice(&self, id: u64) {
        self.db.cancel_permission_advice_request(id);
        self.hooks.progress.wake_all();
    }

    /// Capture a snapshot reference, as its persisted string's bytes.
    pub fn capture_snapshot(&self) -> HostFuture<Vec<u8>> {
        let db = self.db.clone();
        Box::pin(
            self.parked(
                async move { Ok(db.capture_snapshot().await?.to_persisted().into_bytes()) },
            ),
        )
    }

    /// Resolve once write `seq` reached `tier`: at once for `none` and
    /// `local`, on the server's acceptance for `global` (rejecting if it
    /// refused).
    pub fn wait_for(&self, seq: u64, tier: &str) -> HostResult<HostFuture<()>> {
        self.wait_for_seq(seq, tier, true)
    }

    /// `reports`: whether a rejection this wait sees counts as reported, so
    /// a later [`Self::wait_for_sync_global`] doesn't report it
    /// again (an observing wait leaves it to that).
    fn wait_for_seq(&self, seq: u64, tier: &str, reports: bool) -> HostResult<HostFuture<()>> {
        let tier = binding_args::durability_tier(tier)?;
        let db = self.db.clone();
        Ok(Box::pin(self.hooks.progress.parked(async move {
            if reports {
                db.wait_for_transaction(seq, tier).await?;
            } else {
                db.observe_transaction(seq, tier).await?;
            }
            Ok(())
        })))
    }

    /// Resolve once `write` reached `tier`; fail at once with its
    /// rejection, if it was rejected. A wait given the write's `claim`
    /// claims reporting its rejection whenever it reports it itself (see
    /// [`wait_claims_rejection`] and [`claiming`]), so the mutation-error
    /// listener is not told too; an observing wait passes `None`.
    pub fn wait_for_write(
        &self,
        write: &Write,
        tier: &str,
        claim: Option<Rc<Cell<bool>>>,
    ) -> HostResult<HostFuture<()>> {
        if self.node != write.node {
            return Err("write belongs to a different database node".into());
        }
        let fate: HostFuture<()> = if let Some(error) = &write.rejected {
            binding_args::durability_tier(tier)?;
            let error = error.clone();
            Box::pin(async move { Err(HostError::Engine(error)) })
        } else {
            self.wait_for_seq(write.seq, tier, claim.is_some())?
        };
        let Some(claim) = claim else {
            return Ok(fate);
        };
        if wait_claims_rejection(write, tier) {
            claim.set(true);
        }
        Ok(claiming(fate, claim))
    }

    /// Resolve once every local write so far reached the server. Local
    /// durability is the host's store to flush.
    pub fn wait_for_pending_writes_global(&self) -> HostFuture<()> {
        let db = self.db.clone();
        Box::pin(self.hooks.progress.parked(async move {
            db.wait_for_pending_writes(DurabilityTier::Global).await?;
            Ok(())
        }))
    }

    /// TS `waitForSync`: like [`Self::wait_for_pending_writes_global`] for
    /// the writes of `writer` (a trusted session's author bytes; `None` for
    /// this database's own), also failing with a rejection of theirs that
    /// settled before and no wait reported (see [`Db::wait_for_sync`]).
    pub fn wait_for_sync_global(&self, writer: Option<&[u8]>) -> HostResult<HostFuture<()>> {
        let writer = writer.map(|bytes| self.author_of(bytes)).transpose()?;
        let db = self.db.clone();
        Ok(Box::pin(self.hooks.progress.parked(async move {
            db.wait_for_sync(DurabilityTier::Global, writer).await?;
            Ok(())
        })))
    }

    /// How many local commits still wait for the server's verdict.
    pub fn pending_upload_count(&self) -> usize {
        self.db.pending_upload_count()
    }

    /// See [`crate::db::Db::upload_status`].
    pub fn upload_status(&self) -> crate::db::UploadStatus {
        self.db.upload_status()
    }

    /// How far `write`'s upload of large values has got
    /// ([`crate::db::Db::transfer_progress`]); `None` for a write without
    /// them, or one from another database node.
    pub fn transfer_progress(&self, write: &Write) -> Option<crate::db::TransferProgress> {
        if self.node != write.node {
            return None;
        }
        self.db.transfer_progress(write.seq)
    }

    /// Every upload under way and the few that finished last, then the
    /// watched downloads.
    pub fn transfers(&self) -> Vec<HostTransfer> {
        let node = self.node;
        self.db
            .transfers()
            .iter()
            .map(|transfer| HostTransfer::of(node, transfer))
            .collect()
    }

    /// Call `listener` with each transfer whose progress changed
    /// ([`crate::db::Db::subscribe_transfers`]).
    pub fn subscribe_transfers(
        &self,
        mut listener: impl FnMut(Vec<HostTransfer>) + 'static,
    ) -> crate::db::TransferSubscription {
        let node = self.node;
        self.db
            .subscribe_transfers(Box::new(move |transfers: &[crate::db::Transfer]| {
                listener(
                    transfers
                        .iter()
                        .map(|transfer| HostTransfer::of(node, transfer))
                        .collect(),
                );
            }))
    }

    /// See [`crate::db::Db::watch_download`]; `row` is the row id's 16
    /// bytes. Resolves to the watch's id for [`Self::unwatch_download`], or
    /// `None` for a value held inline.
    pub fn watch_download(
        &self,
        table: String,
        row: &[u8],
        column: String,
    ) -> HostResult<HostFuture<Option<u64>>> {
        let row = row_uuid(row)?;
        let db = self.db.clone();
        Ok(Box::pin(async move {
            Ok(db
                .watch_download(&table, row, &column)
                .await?
                .map(|watch| watch.0))
        }))
    }

    /// Stop a [`Self::watch_download`] watch.
    pub fn unwatch_download(&self, watch: u64) {
        self.db.unwatch_download(crate::db::DownloadWatch(watch));
    }

    /// Stop a [`Binding::subscribe_transfers`] listener.
    pub fn unsubscribe_transfers(&self, subscription: crate::db::TransferSubscription) {
        self.db.unsubscribe_transfers(subscription);
    }

    /// See [`crate::db::Db::download_progress`]; `row` is the row id's 16
    /// bytes.
    pub fn download_progress(
        &self,
        table: String,
        row: &[u8],
        column: String,
    ) -> HostResult<HostFuture<Option<crate::db::TransferProgress>>> {
        let row = row_uuid(row)?;
        let db = self.db.clone();
        Ok(Box::pin(async move {
            Ok(db.download_progress(&table, row, &column).await?)
        }))
    }

    /// See [`crate::db::Db::keep_offline_query`]; `query` is a postcard
    /// client query, as for [`Self::subscribe`]. The keep's id.
    pub fn keep_offline_query(
        &self,
        query: &[u8],
        columns: Vec<String>,
    ) -> HostResult<HostFuture<i64>> {
        let prepared = self.db.prepare_client_query(query)?;
        let db = self.db.clone();
        let hooks = self.hooks.clone();
        Ok(Box::pin(async move {
            let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
            let id = db.keep_offline_query(&prepared, &columns).await?;
            // Its read goes upstream, and its fetches start, on a tick.
            hooks.schedule_tick();
            Ok(id.0)
        }))
    }

    /// See [`crate::db::Db::keep_offline`]; `row` is the row id's 16 bytes.
    pub fn keep_offline(
        &self,
        table: String,
        row: &[u8],
        columns: Vec<String>,
    ) -> HostResult<HostFuture<i64>> {
        let row = row_uuid(row)?;
        let db = self.db.clone();
        let hooks = self.hooks.clone();
        Ok(Box::pin(async move {
            let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
            let id = db.keep_offline(&table, row, &columns).await?;
            hooks.schedule_tick();
            Ok(id.0)
        }))
    }

    /// See [`crate::db::Db::release_offline`].
    pub fn release_offline(&self, id: i64) -> HostFuture<()> {
        let db = self.db.clone();
        let hooks = self.hooks.clone();
        Box::pin(async move {
            db.release_offline(crate::db::KeepId(id)).await?;
            hooks.schedule_tick();
            Ok(())
        })
    }

    /// See [`crate::db::Db::kept_progress`].
    pub fn kept_progress(&self, id: i64) -> HostFuture<Option<crate::db::TransferProgress>> {
        let db = self.db.clone();
        Box::pin(async move { Ok(db.kept_progress(crate::db::KeepId(id)).await?) })
    }

    /// See [`crate::db::Db::kept_offline`]: each keep's id, table and
    /// columns.
    pub fn kept_offline(&self) -> HostFuture<Vec<(i64, String, Vec<String>)>> {
        let db = self.db.clone();
        Box::pin(async move {
            Ok(db
                .kept_offline()
                .await?
                .into_iter()
                .map(|kept| (kept.id.0, kept.query.table, kept.columns))
                .collect())
        })
    }

    /// See [`crate::db::Db::pending_upload_rows`].
    pub fn pending_upload_rows(&self, table: &str) -> HostResult<Vec<RowUuid>> {
        Ok(self.db.pending_upload_rows(table)?)
    }

    /// Apply received frames and send what is due; waits wake.
    pub async fn tick(&self) -> HostResult<()> {
        let result = self.db.tick().await;
        // Refusals kept from before (a reopened store's, or ones no
        // listener took) go out again first.
        let requeued = if self.requeue.replace(false) {
            self.db.requeue_rejected_transactions().await
        } else {
            Ok(())
        };
        let rejections = self.db.take_upstream_rejections();
        let delivered = self.hooks.report(self.node, rejections);
        // Delivered: the retry store lets go of their payloads. One no
        // listener took stays, for the next listener or the next open.
        let discarded = async {
            for seq in delivered {
                self.db.discard_rejected_transaction(seq).await?;
            }
            Ok::<_, Error>(())
        }
        .await;
        self.hooks.progress.wake_all();
        // Creator index work the tick left (one table's index per tick, or
        // a failed step's retry): the host ticks for it, now or when due.
        match self.db.creator_index_due_in_ms() {
            Some(0) => self.hooks.schedule_tick(),
            Some(ms) => self.hooks.schedule_tick_after(ms),
            None => {}
        }
        result?;
        requeued?;
        Ok(discarded?)
    }

    /// Report the refusals the retry store still holds again on the next
    /// tick: the host now has a listener for them.
    pub fn redeliver_rejections(&self) {
        self.requeue.set(true);
        self.hooks.schedule_tick();
    }

    /// The slow-query report due now: one line per slow query shape,
    /// naming `app`: the first at once, then at most every 10 seconds. The host
    /// writes the lines where it reports problems (`console.warn`).
    pub fn take_slow_query_report(&self, app: Option<&str>) -> Vec<String> {
        self.db.take_slow_query_report(app)
    }

    /// Report query runs of at least `ms` milliseconds; 0 turns the log
    /// off.
    pub fn set_slow_query_threshold_ms(&self, ms: f64) -> HostResult<()> {
        if !ms.is_finite() || ms < 0.0 {
            return Err(HostError::Argument(format!(
                "slow query threshold must be a non-negative number of milliseconds, not {ms}"
            )));
        }
        self.db.set_slow_query_threshold(
            (ms > 0.0).then(|| std::time::Duration::from_secs_f64(ms / 1000.0)),
        );
        Ok(())
    }

    /// Coalesce a subscription's undelivered deltas past `rows` changed
    /// rows ([`crate::db::Db::set_subscription_backlog_limit`]); `rows` is at least 1.
    pub fn set_subscription_backlog_rows(&self, rows: f64) -> HostResult<()> {
        self.db
            .set_subscription_backlog_limit(backlog_rows(Some(rows))?);
        Ok(())
    }

    /// Make this store the optimistic, non-durable foreground of a durable
    /// relay (a browser tab over its worker): its store starts empty, so
    /// every subscription's opening waits for the relay's answer.
    pub async fn set_non_durable_client(&self) {
        self.db.set_non_durable_client().await;
        self.hooks.progress.wake_all();
    }

    /// Report the path to the authoritative server (`"none" | "attempting"
    /// | "live" | "failed"`, or the TypeScript aliases).
    pub async fn set_remote_link_hint(&self, state: &str) -> HostResult<()> {
        let hint = RemoteLinkHint::from_host_str(state)
            .ok_or_else(|| HostError::Argument(format!("unknown remote link state {state}")))?;
        self.db.set_remote_link_hint(hint).await;
        self.hooks.progress.wake_all();
        Ok(())
    }

    /// Tell the store that the host is connecting its server link, or no
    /// longer is ([`Db::set_upstream_connecting`]).
    pub fn set_upstream_connecting(&self, connecting: bool) {
        self.db.set_upstream_connecting(connecting);
        self.hooks.progress.wake_all();
        // A subscription's held opening is released by a tick.
        self.hooks.schedule_tick();
    }

    // ---- large values ----

    /// Configure upload ingress and unpublished-tree expiry.
    pub fn set_large_value_staging_policy(
        &self,
        incoming_bytes_per_window: f64,
        window_ms: f64,
        max_age_ms: Option<f64>,
    ) -> HostResult<()> {
        let incoming_bytes_per_window =
            checked_u64(incoming_bytes_per_window, "incomingBytesPerWindow")?;
        let window_ms = checked_u64(window_ms, "windowMs")?;
        if window_ms < 1 {
            return Err("windowMs must be at least 1".into());
        }
        let max_age_ms = max_age_ms
            .map(|value| checked_u64(value, "maxAgeMs"))
            .transpose()?
            .unwrap_or(LargeValueStagingPolicy::default().max_age_ms);
        self.db
            .set_large_value_staging_policy(LargeValueStagingPolicy {
                incoming_bytes_per_window,
                window_ms,
                max_age_ms,
                ..LargeValueStagingPolicy::default()
            });
        Ok(())
    }

    /// Begin a streamed large-value mutation of `column`.
    #[allow(clippy::too_many_arguments)]
    pub fn begin_streaming_mutation(
        &self,
        table: String,
        row: &[u8],
        cells: &[u8],
        column: String,
        mutation: Option<&str>,
        author: Option<&[u8]>,
        attribution: Option<&[u8]>,
        updated_at_ms: Option<f64>,
        head: Option<BranchSelector>,
        base: Option<BranchViewBase>,
        transaction: Option<&str>,
    ) -> HostResult<StreamingMutation<Driver>> {
        let identity = match (author, attribution) {
            (Some(_), Some(_)) => {
                return Err(
                    "streaming mutation identity cannot contain both author and attribution".into(),
                );
            }
            (Some(bytes), None) => self.db.session_as_bound(self.author_of(bytes)?),
            (None, Some(bytes)) => {
                self.require_trusted_backend()?;
                WriteIdentity::Attribution(self.author_of(bytes)?)
            }
            (None, None) => WriteIdentity::Database,
        };
        let row = row_uuid(row)?;
        let mut cells = decode_cells(cells)?;
        let mutation = match mutation.unwrap_or("insert") {
            "insert" => StreamingMutationKind::Insert,
            "update" => StreamingMutationKind::Update,
            "upsert" => StreamingMutationKind::Upsert,
            _ => return Err("unknown streaming mutation kind".into()),
        };
        let updated_at_ms = updated_at_ms
            .map(|value| checked_u64(value, "updatedAtMs"))
            .transpose()?;
        if base.is_some() && head.is_none() {
            return Err("streaming mutation base requires a branch head".into());
        }
        if matches!(identity, WriteIdentity::Attribution(_)) && head.is_some() {
            return Err(
                "backend-attributed streaming mutations do not support branch writes".into(),
            );
        }
        let transaction = transaction.map(open_transaction).transpose()?;
        let identity = match transaction {
            Some(id) => self.staged_identity(id, identity)?,
            None => identity,
        };
        let target = match &head {
            Some(head) => crate::options::WriteTarget::BranchView {
                head: head.clone(),
                base: base.clone(),
            },
            None => crate::options::WriteTarget::Root,
        };
        // In a transaction, the row's space is the one the transaction sees.
        let upload = match transaction {
            Some(id) => block_on(self.db.tx_ref(id).begin_streaming_value_upload_for(
                mutation, &table, row, &mut cells, &column, &target,
            ))?,
            None => block_on(self.db.begin_streaming_value_upload_for(
                mutation, &table, row, &mut cells, &column, &target,
            ))?,
        };
        Ok(StreamingMutation {
            state: Some(Box::new(StreamingState {
                binding: self.clone(),
                transaction,
                upload,
                mutation,
                table,
                row,
                cells,
                column,
                identity,
                updated_at_ms,
                head,
                base,
            })),
            failed: false,
        })
    }

    // ---- sync links ----

    /// Connect to the server over byte frames the host carries (each one
    /// postcard `SyncMessage`). Resubscriptions and unsettled commits go
    /// out on the next tick.
    pub fn connect_upstream(&self) -> Link<Driver> {
        let queues = WireQueues::default();
        let transport = Box::new(WireTransportAdapter::current(QueueTransport {
            queues: queues.clone(),
        }));
        let upstream = block_on(self.db.connect_upstream(transport));
        self.hooks.schedule_tick();
        Link {
            binding: self.clone(),
            queues,
            kind: LinkKind::Upstream(Some(upstream)),
        }
    }

    /// Serve a subscriber (another replica) as `identity` with `claims`.
    /// A store configured as a user refuses any other identity (see
    /// [`Db::accept_subscriber`]).
    pub async fn accept_subscriber(
        &self,
        identity: AuthorSubject,
        claims: Cells,
    ) -> HostResult<Link<Driver>> {
        let queues = WireQueues::default();
        let transport = Box::new(WireTransportAdapter::current(QueueTransport {
            queues: queues.clone(),
        }));
        let subscriber = self.db.accept_subscriber(transport, identity).await?;
        self.db.set_identity_claims(identity, claims).await;
        Ok(Link {
            binding: self.clone(),
            queues,
            kind: LinkKind::Subscriber {
                id: Some(subscriber),
                identity,
            },
        })
    }

    /// Close the database (a schema view leaves its owner open). A
    /// runtime's close also ends every wait still parked on it: each fails
    /// "database is closed" and lets go of the database (see
    /// `Progress::close`). The close's last tick settles what it can
    /// first.
    pub async fn close(&self) -> HostResult<()> {
        let closed = self.db.close().await;
        if !self.view {
            self.hooks.progress.close();
        }
        Ok(closed?)
    }
}

/// Permission advice actions from binding arguments.
pub mod advice {
    use super::*;

    /// Would inserting `cells` be allowed?
    pub fn insert(table: String, cells: &[u8]) -> HostResult<PermissionAdviceAction> {
        Ok(PermissionAdviceAction::Insert {
            table,
            cells: decode_cells(cells)?,
        })
    }

    /// Would reading `row` be allowed?
    pub fn read(table: String, row: &[u8]) -> HostResult<PermissionAdviceAction> {
        Ok(PermissionAdviceAction::Read {
            table,
            row: row_uuid(row)?,
        })
    }

    /// Would updating `row` with `patch` be allowed?
    pub fn update(table: String, row: &[u8], patch: &[u8]) -> HostResult<PermissionAdviceAction> {
        Ok(PermissionAdviceAction::Update {
            table,
            row: row_uuid(row)?,
            patch: decode_cells(patch)?,
        })
    }

    /// Would deleting `row` be allowed?
    pub fn delete(table: String, row: &[u8]) -> HostResult<PermissionAdviceAction> {
        Ok(PermissionAdviceAction::Delete {
            table,
            row: row_uuid(row)?,
        })
    }
}

/// The next event of a subscription (see [`Binding::next_event`]).
pub struct NextEvent<
    'a,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    stream: &'a mut SubscriptionStream<Driver>,
    progress: &'a Progress,
}

impl<Driver: SqlConnection + Send> Future for NextEvent<'_, Driver> {
    type Output = SubscriptionEvent;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<SubscriptionEvent> {
        match self.stream.try_next_event() {
            Some(event) => Poll::Ready(event),
            None => {
                self.progress.park(context);
                Poll::Pending
            }
        }
    }
}

/// A subscription event as the host hands it to JavaScript.
#[derive(Clone, Debug, PartialEq)]
pub enum EventChunk {
    /// `{ type: "delta", delta, reset, coalesced, settled, tier }`.
    Delta {
        /// Binding-codec delta bytes.
        delta: Vec<u8>,
        /// Replaces everything delivered so far.
        reset: bool,
        /// A reset that stands for deltas the reader fell too far behind
        /// to be told one by one (a backlog past its limit).
        coalesced: bool,
        /// The result is settled at `tier`.
        settled: bool,
        /// The durability tier, as `Debug`-spelled.
        tier: String,
        /// The rows the result leaves out because the encryption hooks
        /// could not open them, as [`unreadable_json`] spells them, when
        /// the reader is told them (an opening, a reset, or a change):
        /// they replace the list told before.
        unreadable: Option<String>,
    },
    /// `{ type: "closed" }`.
    Closed,
    /// `{ type: "rejected", reason: { type: "ServerFailure", detail,
    /// errorCode } }`.
    Rejected {
        /// Why.
        detail: String,
        /// The rejection's core [`crate::db::ErrorCode`], as its
        /// `as_str` spelling (`"authority_changed"`, …): what a host's
        /// error `code` carries for the same error.
        code: &'static str,
    },
}

/// Rows a read or a subscription left out because the encryption hooks
/// could not open them, as the JSON array of `{ table, id, column, code }`
/// a host hands to JavaScript.
pub fn unreadable_json(rows: &[UnreadableRow]) -> String {
    serde_json::Value::Array(
        rows.iter()
            .map(|row| {
                serde_json::json!({
                    "table": row.table,
                    "id": row.id.0.to_string(),
                    "column": row.column,
                    "code": row.code,
                })
            })
            .collect(),
    )
    .to_string()
}

/// Keep omitted rows, and the position a read of the past was answered at,
/// with their read until JavaScript asks for them.
pub fn reporting_read(
    future: HostFuture<(Vec<u8>, Vec<UnreadableRow>, Option<u64>)>,
    unreadable: Rc<RefCell<Option<String>>>,
    answered: Rc<Cell<Option<u64>>>,
) -> HostFuture<Vec<u8>> {
    Box::pin(async move {
        let (bytes, rows, at) = future.await?;
        if !rows.is_empty() {
            *unreadable.borrow_mut() = Some(unreadable_json(&rows));
        }
        answered.set(at);
        Ok(bytes)
    })
}

/// Encode one subscription event.
pub fn event_chunk(event: SubscriptionEvent) -> HostResult<EventChunk> {
    Ok(match event {
        SubscriptionEvent::Delta {
            reset,
            added,
            updated,
            removed,
            settled,
            tier,
            coalesced,
            unreadable,
            ..
        } => EventChunk::Delta {
            delta: crate::binding_codec::encode_subscription_delta(&added, &updated, &removed)?,
            reset,
            coalesced,
            settled,
            tier: format!("{tier:?}"),
            unreadable: unreadable.map(|rows| unreadable_json(&rows)),
        },
        SubscriptionEvent::Closed => EventChunk::Closed,
        SubscriptionEvent::Rejected { code, reason, .. } => EventChunk::Rejected {
            detail: reason,
            code: code.as_str(),
        },
    })
}

// ---- streaming mutations -----------------------------------------------------------

struct StreamingState<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    binding: Binding<Driver>,
    upload: StreamingValueUpload<Driver>,
    mutation: StreamingMutationKind,
    table: String,
    row: RowUuid,
    cells: Cells,
    column: String,
    identity: WriteIdentity,
    updated_at_ms: Option<u64>,
    head: Option<BranchSelector>,
    base: Option<BranchViewBase>,
    /// The open transaction the finished value is staged in.
    transaction: Option<OpenTransactionId>,
}

/// A large value uploaded in chunks, then published as one row mutation.
/// Each push applies synchronously, so none is in flight when another call
/// arrives. A failed push closes the mutation.
pub struct StreamingMutation<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    state: Option<Box<StreamingState<Driver>>>,
    /// A push failed: the upload takes no more chunks and cannot finish,
    /// but stays for [`StreamingMutation::abort`] to release.
    failed: bool,
}

fn closed() -> HostError {
    "streaming mutation is closed".into()
}

impl<Driver: SqlConnection + Send> StreamingMutation<Driver> {
    /// Upload the next chunk.
    pub fn push(&mut self, chunk: &[u8]) -> HostResult<()> {
        let state = self
            .state
            .as_mut()
            .filter(|_| !self.failed)
            .ok_or_else(closed)?;
        let pushed = block_on(
            state
                .binding
                .db
                .push_streaming_value_upload(&mut state.upload, chunk),
        );
        self.failed = pushed.is_err();
        Ok(pushed?)
    }

    /// Publish the uploaded value as the row mutation.
    pub fn finish(&mut self) -> HostResult<Write> {
        if self.failed {
            return Err(closed());
        }
        if self
            .state
            .as_ref()
            .is_some_and(|state| state.transaction.is_some())
        {
            return Err(HostError::Argument(
                "a streaming mutation begun in a transaction finishes in it".into(),
            ));
        }
        let state = *self.state.take().ok_or_else(closed)?;
        let write = block_on(state.binding.db.finish_streaming_value_upload(
            state.upload,
            state.mutation,
            &state.table,
            state.row,
            state.cells,
            &state.column,
            state.identity,
            state.updated_at_ms,
            state.head,
            state.base,
        ));
        state.binding.write(write)
    }

    /// Whether the mutation began in a transaction, and so finishes with
    /// [`Self::finish_in_transaction`].
    pub fn in_transaction(&self) -> bool {
        self.state
            .as_ref()
            .is_some_and(|state| state.transaction.is_some())
    }

    /// Stage the uploaded value's row mutation in the transaction the
    /// mutation began in. Like any staged write, a refusal decided by the
    /// row's stored state is reported by the commit.
    pub fn finish_in_transaction(&mut self) -> HostResult<()> {
        if self.failed {
            return Err(closed());
        }
        let Some(id) = self.state.as_ref().and_then(|state| state.transaction) else {
            return Err(HostError::Argument(
                "a streaming mutation begun outside a transaction finishes with finish".into(),
            ));
        };
        let state = *self.state.take().ok_or_else(closed)?;
        let staged = block_on(state.binding.db.tx_ref(id).finish_streaming_value_upload(
            state.upload,
            state.mutation,
            &state.table,
            state.row,
            state.cells,
            &state.column,
            state.identity,
            state.updated_at_ms,
            state.head,
            state.base,
        ));
        state.binding.staged(id, staged)
    }

    /// Set a streamed insert's `addCreatorAsMember` before it finishes
    /// (`Some(false)`: create the space without its creator's membership).
    pub fn set_add_creator_as_member(&mut self, add: Option<bool>) -> HostResult<()> {
        let state = self.state.as_mut().ok_or_else(closed)?;
        state.upload.set_add_creator_as_member(add);
        Ok(())
    }

    /// Drop the upload; `false` when already closed.
    pub fn abort(&mut self) -> HostResult<bool> {
        let Some(state) = self.state.take() else {
            return Ok(false);
        };
        block_on(state.binding.db.abort_streaming_value_upload(state.upload))?;
        Ok(true)
    }
}

// ---- links ---------------------------------------------------------------------------

/// The frame queues between a link and its host carrier.
#[derive(Clone, Default)]
pub struct WireQueues {
    inbound: Rc<RefCell<VecDeque<Vec<u8>>>>,
    outbound: Rc<RefCell<VecDeque<Vec<u8>>>>,
    outbound_ready: Rc<RefCell<Option<Box<dyn Fn()>>>>,
    /// The optional features the host negotiated with the peer
    /// ([`Link::set_features`]).
    features: Rc<std::cell::Cell<crate::wire::WireFeatures>>,
    /// Whether the host reported them ([`Link::set_features`]): until it
    /// does, the link's features are unknown, not absent.
    features_known: Rc<std::cell::Cell<bool>>,
}

struct QueueTransport {
    queues: WireQueues,
}

impl WireTransport for QueueTransport {
    fn send_frame(&mut self, frame: Vec<u8>) -> Result<(), TransportError> {
        self.queues.outbound.borrow_mut().push_back(frame);
        if let Some(ready) = self.queues.outbound_ready.borrow().as_ref() {
            ready();
        }
        Ok(())
    }

    fn try_recv_frame(&mut self) -> Option<Vec<u8>> {
        self.queues.inbound.borrow_mut().pop_front()
    }

    fn features(&self) -> crate::wire::WireFeatures {
        self.queues.features.get()
    }

    fn features_known(&self) -> bool {
        self.queues.features_known.get()
    }
}

enum LinkKind {
    Upstream(Option<Upstream>),
    Subscriber {
        id: Option<SubscriberId>,
        identity: AuthorSubject,
    },
}

/// One sync link, carried by the host as byte frames. The database's tick
/// applies received frames and produces outbound ones.
pub struct Link<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    binding: Binding<Driver>,
    queues: WireQueues,
    kind: LinkKind,
}

impl<Driver: SqlConnection + Send> Link<Driver> {
    /// The binding this link belongs to.
    pub fn binding(&self) -> &Binding<Driver> {
        &self.binding
    }

    /// The optional wire features the host negotiated with the peer in
    /// its `Hello`. An upstream link uses them to decide what it may send:
    /// a serializable commit that read through a branch view goes only to
    /// a peer with [`crate::wire::FEATURE_SERIALIZABLE_BRANCH_READS`].
    ///
    /// Until the host calls it, the link's features are unknown: an
    /// upstream link is not read as one that predates a feature
    /// ([`crate::wire::WireTransport::features_known`]).
    pub fn set_features(&self, features: crate::wire::WireFeatures) {
        self.queues.features.set(features);
        self.queues.features_known.set(true);
        self.binding.hooks.schedule_tick();
    }

    /// Frames received from the peer; applied on the next tick.
    pub fn receive(&self, frames: impl IntoIterator<Item = Vec<u8>>) {
        self.queues.inbound.borrow_mut().extend(frames);
        self.binding.hooks.schedule_tick();
    }

    /// Frames to send to the peer, oldest first.
    pub fn take_outbound(&self) -> Vec<Vec<u8>> {
        self.queues.outbound.borrow_mut().drain(..).collect()
    }

    /// How many frames are waiting to be sent.
    pub fn outbound_len(&self) -> usize {
        self.queues.outbound.borrow().len()
    }

    /// A count of the frames waiting to be sent that outlives this borrow,
    /// for a host that reports it after an async tick.
    pub fn outbound_counter(&self) -> impl Fn() -> usize + 'static {
        let outbound = Rc::clone(&self.queues.outbound);
        move || outbound.borrow().len()
    }

    /// Called whenever a frame is queued to send (`None` clears it).
    pub fn set_outbound_ready(&self, ready: Option<Box<dyn Fn()>>) {
        *self.queues.outbound_ready.borrow_mut() = ready;
    }

    /// Rebind a subscriber link's claims.
    pub async fn update_claims(&self, claims: serde_json::Value) -> HostResult<()> {
        let LinkKind::Subscriber { identity, .. } = self.kind else {
            return Err("transport is not a subscriber link".into());
        };
        let claims = self::claims(identity, claims)?;
        self.binding.db.set_identity_claims(identity, claims).await;
        self.binding.hooks.progress.wake_all();
        Ok(())
    }

    /// Why the database dropped this upstream link on its own (see
    /// [`Db::upstream_refusal`]): the host stops the link instead of keeping
    /// a socket nothing syncs over, and reports why, as `code` and message.
    /// `None` for a link that stands, a closed one, or a subscriber link.
    pub fn upstream_refusal(&self) -> Option<Error> {
        match &self.kind {
            LinkKind::Upstream(Some(upstream)) => self.binding.db.upstream_refusal(upstream),
            _ => None,
        }
    }

    /// Detach the link; `false` when already closed.
    pub fn close(&mut self) -> bool {
        match &mut self.kind {
            LinkKind::Upstream(upstream) => {
                let detached = upstream
                    .take()
                    .is_some_and(|upstream| self.binding.db.detach_connection(&upstream));
                if detached {
                    // A subscription's opening held for this link's answer is
                    // released by a tick.
                    self.binding.hooks.schedule_tick();
                }
                detached
            }
            LinkKind::Subscriber { id, .. } => match id.take() {
                Some(id) => {
                    self.binding.db.disconnect_subscriber(id);
                    true
                }
                None => false,
            },
        }
    }
}
