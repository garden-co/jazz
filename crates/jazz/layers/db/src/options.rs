//! The plain types of the `Db` API: configuration, identities, read and
//! write options, the error type, and host scheduling hooks.

use std::time::Duration;

use crate::ids::{AuthorSubject, NodeUuid, RowUuid};
use crate::protocol::{BranchSelector, BranchViewBase, ReadViewSourceSpec, ReadViewSpec};
use crate::schema::JazzSchema;

pub use crate::local_executor::block_on;

/// Identity attached to locally-authored writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct DbIdentity {
    /// Node identity.
    pub node: NodeUuid,
    /// Application author identity.
    pub author: AuthorSubject,
}

/// Configuration for [`crate::db::Db::open`] and [`crate::db::Db::open_at`].
pub struct DbConfig {
    /// Runtime schema.
    pub schema: JazzSchema,
    /// Local identity.
    pub(crate) identity: DbIdentity,
    /// Row id source used by inserts. `None` selects the production source.
    pub(crate) id_source: Option<Box<dyn RowIdSource>>,
    /// Where settled large-value leaf bytes live. `None` keeps them in the
    /// SQLite file ([`crate::chunk_store`]).
    pub chunk_store: Option<std::sync::Arc<dyn crate::chunk_store::ChunkStore>>,
    /// The host runs chunk-store I/O ([`crate::db::Db::take_chunk_io`])
    /// and the tick never awaits it.
    pub host_chunk_io: bool,
    /// The wall clock (Unix ms) the store draws commit positions from, as
    /// hybrid-clock timestamps ([`crate::db::shard`]), so the positions of
    /// every store compare by time. `None` reads the system clock
    /// ([`crate::db::shard::wall_clock_ms`]).
    pub clock: Option<Box<dyn Fn() -> u64>>,
    /// The app's earlier schema versions and the lenses between them, as
    /// it ships them. A store that has not admitted `schema` admits the
    /// versions on a lens path to it first, so it stores each column where
    /// the authority does without asking (SPEC 10.7).
    pub migrations: Migrations,
    /// What admitting `migrations` leaves for `schema`, computed by the
    /// app's tooling: a store without tables opens under `schema` alone.
    pub current: Option<crate::current::CurrentVersion>,
    /// Lowers the app's migrations once something needs them, instead of
    /// `migrations`.
    pub(crate) later: Option<LaterMigrations>,
    /// Not for a store whose file another build may open: it needs every
    /// version's names there (see [`crate::current`]).
    pub(crate) may_open_alone: bool,
    /// The node SYSTEM provenance names, when it is not this replica's own:
    /// a backend that draws a fresh node per open keeps one stable subject.
    pub(crate) system_node: Option<NodeUuid>,
    /// The client's encryption hooks (see [`DbConfig::with_e2ee`]).
    #[cfg(feature = "e2ee-client")]
    pub(crate) e2ee: Option<std::rc::Rc<dyn crate::e2ee::E2eeHooks>>,
    /// Add the signed-in creator to a new encryption space.
    pub add_creator_as_member: bool,
    /// How long an authority keeps a deleted row of a table whose deleted
    /// rows it purges, such as superseded space-key deliveries (ms):
    /// [`crate::db::DEFAULT_PURGE_HORIZON_MS`] unless set. A replica back
    /// within it resumes its reads of those tables; one away longer reads
    /// them afresh.
    pub purge_horizon_ms: u64,
}

/// The app's migrations, not read yet.
pub(crate) type LaterMigrations = std::rc::Rc<dyn Fn() -> Result<Migrations, String>>;

/// Schema versions and the lenses between them (see
/// [`DbConfig::with_migrations`]).
#[derive(Clone, Debug, Default)]
pub struct Migrations {
    pub schemas: Vec<JazzSchema>,
    pub lenses: Vec<crate::protocol::MigrationLens>,
}

impl DbConfig {
    /// Build a config using the production row id source.
    pub fn new(schema: JazzSchema, identity: DbIdentity) -> Self {
        Self {
            schema,
            identity,
            id_source: None,
            chunk_store: None,
            host_chunk_io: false,
            clock: None,
            migrations: Migrations::default(),
            current: None,
            later: None,
            may_open_alone: true,
            system_node: None,
            #[cfg(feature = "e2ee-client")]
            e2ee: None,
            add_creator_as_member: false,
            purge_horizon_ms: crate::db::DEFAULT_PURGE_HORIZON_MS,
        }
    }

    /// Seal writes and open reads with `hooks`, the client's end-to-end
    /// encryption ([`crate::e2ee`]), from the moment the database opens.
    /// A database with hooks never serves as the authority.
    ///
    /// The hooks must be built from the app's own declarations, the ones
    /// its files declare for the schema this configuration opens: the
    /// database cannot compare them (the schema carries none), and hooks
    /// built from other declarations would leave declared columns unsealed.
    /// Opening an encrypted app ([`crate::binding_host::refuse_encrypted_app`])
    /// checks only that the hooks say they were built from an encrypted app's
    /// declarations ([`crate::e2ee::E2eeHooks::built_from_encrypted_app`]), which may
    /// be empty for a version that declares no encrypted column.
    #[cfg(feature = "e2ee-client")]
    pub fn with_e2ee(mut self, hooks: std::rc::Rc<dyn crate::e2ee::E2eeHooks>) -> Self {
        self.e2ee = Some(hooks);
        self
    }

    /// Open a store without tables under the schema alone, by what
    /// admitting the app's migrations would leave for it
    /// ([`crate::db::current_version`]). The migrations are still passed: a
    /// store that needs an earlier version admits them then.
    pub fn with_current_version(mut self, current: crate::current::CurrentVersion) -> Self {
        self.current = Some(current);
        self
    }

    /// Ship the app's migrations as [`DbConfig::with_migrations`] does,
    /// lowered by `lower` only if the store turns out to need them.
    pub fn with_later_migrations(
        mut self,
        lower: impl Fn() -> Result<Migrations, String> + 'static,
    ) -> Self {
        self.later = Some(std::rc::Rc::new(lower));
        self
    }

    /// Open along the app's migrations whatever its tooling computed.
    pub(crate) fn admit_history(&mut self) -> Result<(), Error> {
        self.may_open_alone = false;
        self.current = None;
        self.lower_migrations()
    }

    /// Lower the migrations left for later.
    pub(crate) fn lower_migrations(&mut self) -> Result<(), Error> {
        if let Some(lower) = self.later.take() {
            self.migrations = lower().map_err(|error| Error::new(ErrorCode::Schema, error))?;
        }
        Ok(())
    }

    /// Override the row id source, typically with [`SeededRowIdSource`] in tests.
    pub fn with_id_source(mut self, id_source: impl RowIdSource + 'static) -> Self {
        self.id_source = Some(Box::new(id_source));
        self
    }

    /// Keep settled large-value leaf bytes in `store` instead of the SQLite
    /// file. A store that once had one must always be opened with it.
    pub fn with_chunk_store(
        mut self,
        store: std::sync::Arc<dyn crate::chunk_store::ChunkStore>,
    ) -> Self {
        self.chunk_store = Some(store);
        self
    }

    /// Have the host run the chunk store's I/O: [`crate::db::Db::tick`]
    /// then never awaits it, and the host takes each batch with
    /// [`crate::db::Db::take_chunk_io`], runs it where it likes (a network
    /// store on its own runtime) and hands the outcome back with
    /// [`crate::db::Db::finish_chunk_io`]. For hosts whose tick is
    /// synchronous, so a slow bucket never stalls sync.
    pub fn with_host_chunk_io(mut self) -> Self {
        self.host_chunk_io = true;
        self
    }

    /// Keep deleted rows of purged tables for `ms` before the authority
    /// removes them ([`DbConfig::purge_horizon_ms`]). Zero purges a row in
    /// the tick after its delete, once that tick fanned it out.
    pub fn with_purge_horizon_ms(mut self, ms: u64) -> Self {
        self.purge_horizon_ms = ms;
        self
    }

    /// Draw commit positions from `clock` (Unix ms) instead of the system
    /// clock: a simulation's virtual time, or a skewed clock in a test.
    pub fn with_clock(mut self, clock: impl Fn() -> u64 + 'static) -> Self {
        self.clock = Some(Box::new(clock));
        self
    }

    /// Ship the app's earlier `schemas` and the `lenses` between them (see
    /// [`DbConfig::migrations`]).
    pub fn with_migrations(
        mut self,
        schemas: Vec<JazzSchema>,
        lenses: Vec<crate::protocol::MigrationLens>,
    ) -> Self {
        self.migrations = Migrations { schemas, lenses };
        self
    }
}

/// Source of uuidv7-shaped row ids for inserts.
pub trait RowIdSource {
    /// Return the next row id.
    fn next_row_id(&mut self) -> RowUuid;
}

/// Production row id source using the system clock and OS randomness.
///
/// Tests and simulations should use [`SeededRowIdSource`] instead.
#[derive(Clone, Debug, Default)]
pub struct ProductionRowIdSource;

impl RowIdSource for ProductionRowIdSource {
    fn next_row_id(&mut self) -> RowUuid {
        RowUuid(uuid::Uuid::now_v7())
    }
}

/// Deterministic uuidv7-shaped row id source for tests and simulations.
#[derive(Clone, Debug)]
pub struct SeededRowIdSource {
    millis: u64,
    state: u64,
}

impl SeededRowIdSource {
    /// Create a deterministic source from a caller-provided seed.
    pub fn new(seed: u64) -> Self {
        Self {
            millis: seed & ((1_u64 << 48) - 1),
            state: seed ^ 0x9e37_79b9_7f4a_7c15,
        }
    }
}

impl RowIdSource for SeededRowIdSource {
    fn next_row_id(&mut self) -> RowUuid {
        let millis = self.millis & ((1_u64 << 48) - 1);
        self.millis = self.millis.wrapping_add(1);

        let rand_a = (splitmix64(&mut self.state) & 0x0fff) as u16;
        let rand_b = splitmix64(&mut self.state) & ((1_u64 << 62) - 1);

        let mut bytes = [0_u8; 16];
        bytes[..6].copy_from_slice(&millis.to_be_bytes()[2..]);
        let version_and_rand_a = 0x7000_u16 | rand_a;
        bytes[6..8].copy_from_slice(&version_and_rand_a.to_be_bytes());
        let variant_and_rand_b = 0x8000_0000_0000_0000_u64 | rand_b;
        bytes[8..16].copy_from_slice(&variant_and_rand_b.to_be_bytes());
        RowUuid::from_bytes(bytes)
    }
}

fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Where a read gets its results and whether it includes pending writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub enum ReadTier {
    /// Include local data and pending writes, and request results upstream.
    LocalFirst,
    /// Read the server-confirmed view without a pending-write overlay.
    Remote,
    /// Include locally known data and pending writes without requesting upstream results.
    LocalOnly,
}

/// One-shot read options.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct ReadOpts {
    /// Read semantics.
    pub tier: ReadTier,
    /// Semantic read view to evaluate against.
    pub read_view: ReadViewSpec,
    /// What to do with an unsettled opening. Host read-option state only; an
    /// absent serde field is [`FirstLoad::Deliver`].
    #[serde(default)]
    pub first_load: FirstLoad,
    /// Large-capable columns whose changes a subscription's updated rows
    /// also carry as splices from the row's previous result (SPEC 19.12).
    #[serde(default)]
    pub splices: Vec<String>,
    /// A subscription's backlog limit, overriding the store's
    /// ([`crate::db::Db::set_subscription_backlog_limit`]): how many changed
    /// rows its undelivered deltas may hold before they coalesce into one
    /// reset of the current result.
    #[serde(default)]
    pub backlog_rows: Option<std::num::NonZeroUsize>,
    /// Read the database as it was at a past moment (SPEC 11.1): a one-shot
    /// read, never live, answered by the authority (a client asks the
    /// server). `None` reads the current state.
    #[serde(default)]
    pub as_of: Option<AsOf>,
}

/// The moment an [`ReadOpts::as_of`] read reads the database at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize)]
pub enum AsOf {
    /// A wall-clock time, in Unix ms: the state just after every commit
    /// accepted at or before it (`at_time`, `INV-TIME-3`).
    Time(u64),
    /// An exact authority position: the state just after the commit at it.
    /// Internal: for tests and callers that hold a position already.
    Position(u64),
}

impl AsOf {
    /// The last authority position at or before this moment. Positions are
    /// hybrid-clock timestamps ([`crate::db::shard::hlc`]), so a time
    /// resolves by arithmetic: the last position of its millisecond, or 0
    /// before the first one positions can name.
    pub fn position(self) -> u64 {
        match self {
            Self::Position(at) => at,
            Self::Time(ms) if ms < crate::db::shard::HLC_EPOCH_MS => 0,
            Self::Time(ms) => {
                crate::db::shard::hlc(ms) | ((1 << crate::db::shard::HLC_COUNTER_BITS) - 1)
            }
        }
    }
}

impl Default for ReadOpts {
    fn default() -> Self {
        Self {
            tier: ReadTier::LocalFirst,
            read_view: ReadViewSpec::default(),
            first_load: FirstLoad::Deliver,
            splices: Vec::new(),
            backlog_rows: None,
            as_of: None,
        }
    }
}

impl ReadOpts {
    /// Construct a read from product semantics.
    pub fn for_read_tier(tier: ReadTier) -> Self {
        Self {
            tier,
            ..Self::default()
        }
    }

    /// Deliver `columns`' changes in updated rows as splices too.
    pub fn with_splices(mut self, columns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.splices = columns.into_iter().map(Into::into).collect();
        self
    }

    /// Coalesce this subscription's undelivered deltas past `rows` changed
    /// rows (see [`ReadOpts::backlog_rows`]).
    pub fn with_backlog_rows(mut self, rows: std::num::NonZeroUsize) -> Self {
        self.backlog_rows = Some(rows);
        self
    }

    /// Read as of `as_of` (see [`ReadOpts::as_of`]).
    pub fn as_of(mut self, as_of: AsOf) -> Self {
        self.as_of = Some(as_of);
        self
    }

    /// Evaluate the query as a live head branch composed over an optional base.
    pub fn branch_view(mut self, head: BranchSelector, base: Option<BranchViewBase>) -> Self {
        self.read_view.source = ReadViewSourceSpec::BranchView { head, base };
        self
    }
}

/// How long a local-first read with [`FirstLoad::WaitForRemote`] keeps
/// waiting while the host reports [`RemoteLinkHint::Attempting`].
pub const REMOTE_LINK_ATTEMPT_WINDOW: Duration = Duration::from_secs(5);

/// What a local-first read does with its first load (its unsettled opening).
///
/// This is a host read option, not a durable encoding: it is never persisted
/// or sent to a peer.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Deserialize, serde::Serialize,
)]
pub enum FirstLoad {
    /// Deliver the opening as evaluated (ordinary local-first behaviour).
    #[default]
    Deliver,
    /// Withhold the unsettled local opening for at most `timeout_ms` while the
    /// remote could answer, then behave like local-first. A zero timeout is
    /// [`FirstLoad::Deliver`].
    WaitForRemote {
        /// The longest the opening may wait, in milliseconds.
        timeout_ms: u64,
    },
}

/// What the host knows about the path to the authoritative server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteLinkHint {
    /// No server is configured; nothing can answer remotely.
    NoServer,
    /// A connection attempt has started and has neither succeeded nor failed.
    Attempting,
    /// The path to the server is admitted and serviceable.
    Live,
    /// The attempt failed, the link is backing off, or the application
    /// disconnected explicitly. Nothing waits.
    Failed,
}

impl RemoteLinkHint {
    /// Parse the host binding spelling. `connecting`, `connected` and
    /// `unavailable` are accepted as aliases for the TypeScript link-state
    /// names.
    pub(crate) fn from_host_str(value: &str) -> Option<Self> {
        match value {
            "none" | "None" | "no-server" | "NoServer" => Some(Self::NoServer),
            "attempting" | "Attempting" | "connecting" | "Connecting" => Some(Self::Attempting),
            "live" | "Live" | "connected" | "Connected" => Some(Self::Live),
            "failed" | "Failed" | "unavailable" | "Unavailable" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// The claims a session write is checked with.
pub type SessionClaims = std::sync::Arc<std::collections::BTreeMap<String, crate::records::Value>>;

/// Identity used to author and authorize a standalone write.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum WriteIdentity {
    /// Use the identity that opened the database.
    #[default]
    Database,
    /// Author and authorize the write as this trusted session identity,
    /// with these claims: those of the session the write is made in.
    ///
    /// The claims travel with the write; nothing falls back to the claims
    /// registered for the account (`Db::set_identity_claims`), which are one
    /// per account. Two sessions of one account with different claims (one
    /// per organisation, say) so each write under their own.
    Session(AuthorSubject, SessionClaims),
    /// Attribute provenance while retaining the database identity as policy subject.
    Attribution(AuthorSubject),
}

impl WriteIdentity {
    /// A session write by `author`, checked with `claims`.
    pub fn session(
        author: AuthorSubject,
        claims: std::collections::BTreeMap<String, crate::records::Value>,
    ) -> Self {
        WriteIdentity::Session(author, std::sync::Arc::new(claims))
    }

    /// The session author, for a session write.
    pub fn session_author(&self) -> Option<AuthorSubject> {
        match self {
            WriteIdentity::Session(author, _) => Some(*author),
            _ => None,
        }
    }
}

/// Exact branch selected by an insert or restore.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum ExactWriteTarget {
    /// Write to the database's current root branch.
    #[default]
    Root,
    /// Write to one exact branch key.
    Branch(BranchSelector),
}

/// Root or head-over-base view selected by an update, upsert, or delete.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum WriteTarget {
    /// Write to the database's current root branch.
    #[default]
    Root,
    /// Write through a branch view, materializing inherited state in `head`.
    BranchView {
        /// Exact branch receiving the local write.
        head: BranchSelector,
        /// Optional inherited base view visible below `head`.
        base: Option<BranchViewBase>,
    },
}

/// Options for inserts.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct InsertOptions {
    /// Caller-supplied row id, or a generated UUIDv7 row id when omitted.
    pub row_id: Option<RowUuid>,
    /// Standalone-write identity. Transactions use the identity chosen when opened.
    pub identity: WriteIdentity,
    /// Exact branch receiving the row.
    pub target: ExactWriteTarget,
    /// Explicit provenance timestamp, or the database clock when omitted.
    pub updated_at_ms: Option<u64>,
    /// Disable automatic creator membership for this insert.
    pub add_creator_as_member: Option<bool>,
}

/// Options for updates.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpdateOptions {
    /// Standalone-write identity. Transactions use the identity chosen when opened.
    pub identity: WriteIdentity,
    /// Root or branch view through which the patch is applied.
    pub target: WriteTarget,
    /// Explicit provenance timestamp, or the database clock when omitted.
    pub updated_at_ms: Option<u64>,
}

/// Options for upserts.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpsertOptions {
    /// Standalone-write identity. Transactions use the identity chosen when opened.
    pub identity: WriteIdentity,
    /// Root or branch view through which the upsert is applied.
    pub target: WriteTarget,
    /// Explicit provenance timestamp, or the database clock when omitted.
    pub updated_at_ms: Option<u64>,
}

/// Options for deletes.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DeleteOptions {
    /// Standalone-write identity. Transactions use the identity chosen when opened.
    pub identity: WriteIdentity,
    /// Root or branch view through which the row is deleted.
    pub target: WriteTarget,
    /// Explicit provenance timestamp, or the database clock when omitted.
    pub updated_at_ms: Option<u64>,
}

/// Options for restores.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RestoreOptions {
    /// Standalone-write identity. Transactions use the identity chosen when opened.
    pub identity: WriteIdentity,
    /// Exact branch whose deletion is restored.
    pub target: ExactWriteTarget,
    /// Explicit provenance timestamp, or the database clock when omitted.
    pub updated_at_ms: Option<u64>,
}

/// Public API error with stable machine-readable codes.
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
pub struct Error {
    /// Stable error code.
    pub code: ErrorCode,
    /// The finer kind within `code`, when callers act on it: they classify
    /// by this, never by matching `message`.
    #[serde(default)]
    pub reason: Option<Reason>,
    /// Human-readable detail.
    pub message: String,
    /// The encrypted space a call needs a key for, when it was refused for
    /// that (reasons [`Reason::KeyPending`] and [`Reason::SpacePending`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub space: Option<SpaceAddress>,
}

/// An encrypted space's address: the catalogue identity of its space table
/// and the space row's ID, both as UUID strings (E2EE protocol §1.3).
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Deserialize, serde::Serialize,
)]
pub struct SpaceAddress {
    pub scope_id: String,
    pub identifier: String,
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.code {
            ErrorCode::TransactionConflict => {
                write!(formatter, "(transaction_conflict): {}", self.message)
            }
            _ => write!(formatter, "{:?}: {}", self.code, self.message),
        }
    }
}

impl std::error::Error for Error {}

impl Error {
    #[doc(hidden)]
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            reason: None,
            message: message.into(),
            space: None,
        }
    }

    /// An error of a kind callers tell apart by [`Error::reason`].
    #[doc(hidden)]
    pub fn with_reason(code: ErrorCode, reason: Reason, message: impl Into<String>) -> Self {
        Self {
            code,
            reason: Some(reason),
            message: message.into(),
            space: None,
        }
    }

    /// The authority rejected a serializable commit because a read it made
    /// no longer holds. The message is the text earlier bindings matched.
    pub(crate) fn serialization_conflict() -> Self {
        Self::with_reason(
            ErrorCode::WriteRejected,
            Reason::SerializationConflict,
            "SerializationConflict (reason: Serializable transaction conflicted with another write)",
        )
    }

    /// Whether the authority rejected this serializable commit as a conflict.
    pub fn is_serialization_conflict(&self) -> bool {
        self.reason == Some(Reason::SerializationConflict)
    }

    /// Whether this serializable transaction conflicted, at the replica or
    /// at the authority: running it again may succeed.
    pub fn is_conflict(&self) -> bool {
        self.code == ErrorCode::TransactionConflict || self.is_serialization_conflict()
    }
}

impl From<crate::query::QueryError> for Error {
    fn from(error: crate::query::QueryError) -> Self {
        Self::new(ErrorCode::Query, error.to_string())
    }
}

/// Why an error happened, finer than its [`ErrorCode`]: the kinds the
/// engine, hosts and bindings act on differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// A write policy denied the write (code `WriteRejected`).
    AuthorizationDenied,
    /// The write's explicit timestamp is too far ahead of the authority's
    /// clock (code `WriteRejected`, SPEC 3, INV-TX-7).
    ClientClockTooFarAhead,
    /// A read the serializable commit made no longer holds at the
    /// authority (code `WriteRejected`).
    SerializationConflict,
    /// A write to, or an insert reusing the id of, a deleted row (code
    /// `WriteRejected`).
    RowAlreadyDeleted,
    /// An insert reusing a live row's id (code `WriteRejected`).
    RowAlreadyExists,
    /// A restore of a live row (code `WriteRejected`).
    RowNotDeleted,
    /// A new row, or restored content, without a value for a required
    /// column (code `WriteRejected`).
    MissingRequired,
    /// A mergeable commit that would move a row to another branch (code
    /// `Schema`).
    BranchMove,
    /// A read needs large-value chunks this replica requested from
    /// upstream but has not received yet (code `NotObserved`).
    MissingChunks,
    /// The write was built on an unsettled write that the authority rejected
    /// or that never arrived, so it is rejected too (code `WriteRejected`,
    /// SPEC 4 §4.6).
    PredecessorRejected,
    /// The app took back a write that waited for its space's key (code
    /// `WriteRejected`, E2EE protocol §5.4): it never left this device.
    WriteDiscarded,
    /// The write was made through a schema version the server has not
    /// deployed: the app was released ahead of its schema (code
    /// `WriteRejected`, SPEC 8.9).
    SchemaVersionNotDeployed,
    /// A store configured as one user was asked to serve a session of
    /// another identity (code `Protocol`): relays serve one identity.
    IdentityMismatch,
    /// An upstream's catalogue named a schema version this build cannot read
    /// (a column type or other variant it does not know): the version is
    /// skipped and the store keeps syncing the versions it knows (code
    /// `Schema`).
    SchemaVersionUnsupported,
    /// A write, query or strict read needs the key of an encrypted space
    /// that this device does not hold (code `NotObserved`, E2EE protocol
    /// §7). Nothing of the call was applied; [`Error::space`] names the
    /// space.
    #[serde(rename = "key-pending")]
    KeyPending,
    /// An encrypted write to a space that has no valid root, which this
    /// device may not create (code `WriteRejected`, E2EE protocol §3.2,
    /// §7). [`Error::space`] names the space.
    #[serde(rename = "space-pending")]
    SpacePending,
    /// A commit that authors an encrypted text column, from a link that did
    /// not negotiate `FEATURE_ENCRYPTED_TEXT_MERGE` (code `WriteRejected`,
    /// SPEC 8 §8.1.1, E2EE protocol §5.7): its writer would build on values
    /// as sent and drop other writers' edits.
    #[serde(rename = "encrypted-text-merge-unsupported")]
    EncryptedTextMergeUnsupported,
    /// A strict read of a cell of an encrypted text column whose effective
    /// value this device cannot establish yet: its merge inputs are not
    /// held (code `NotObserved`, E2EE protocol §4.4, §5.7). A strict read
    /// never returns the value as sent and never skips the row.
    #[serde(rename = "merge-pending")]
    MergePending,
    /// The write needs a text merge by a merge-function version (`MERGE_FN`)
    /// this build does not implement: its column is pinned to a newer one
    /// than the server runs. The merge is refused, never run by another
    /// version (code `WriteRejected`, E2EE §5.7, SPEC 4 `INV-HIST-24`).
    UnsupportedMergeFunction,
    /// A resolution names no mark at its cell and seq (code
    /// `WriteRejected`, E2EE protocol R20, §7).
    #[serde(rename = "no-such-pending")]
    NoSuchPending,
    /// A resolution of a mark that has one already: the first stands (code
    /// `WriteRejected`, E2EE protocol R20, §7).
    #[serde(rename = "already-resolved")]
    AlreadyResolved,
    /// A resolution whose inputs digest is not its mark's (code
    /// `WriteRejected`, E2EE protocol R20, §7).
    #[serde(rename = "stale-inputs")]
    StaleInputs,
    /// A resolution framed wrong: its `kind` and `value` disagree, or its
    /// value is no cell record (code `WriteRejected`, E2EE protocol R20,
    /// §7).
    #[serde(rename = "malformed")]
    Malformed,
    /// A text-merging or chunked write built on a version a history
    /// truncation removed: it has no base to merge or apply over (code
    /// `WriteRejected`, SPEC 4 §4.10).
    BaseTruncated,
    /// A write to a row an erasure removed: an erased row is never
    /// updated, deleted, restored or re-created (code `WriteRejected`,
    /// SPEC 4 §4.11).
    RowErased,
    /// This store refused to send a write again, or to pass it on, and does
    /// not know whether its server applied it before (code `WriteRejected`,
    /// SPEC 4 §4.3). Unlike after any other rejection, the write may be in
    /// place: read the row before making it again.
    OutcomeUnknown,
}

impl Reason {
    /// Every reason, in declaration order.
    pub const ALL: [Reason; 26] = [
        Reason::AuthorizationDenied,
        Reason::ClientClockTooFarAhead,
        Reason::SerializationConflict,
        Reason::RowAlreadyDeleted,
        Reason::RowAlreadyExists,
        Reason::RowNotDeleted,
        Reason::MissingRequired,
        Reason::BranchMove,
        Reason::MissingChunks,
        Reason::PredecessorRejected,
        Reason::WriteDiscarded,
        Reason::SchemaVersionNotDeployed,
        Reason::IdentityMismatch,
        Reason::SchemaVersionUnsupported,
        Reason::KeyPending,
        Reason::SpacePending,
        Reason::EncryptedTextMergeUnsupported,
        Reason::MergePending,
        Reason::UnsupportedMergeFunction,
        Reason::NoSuchPending,
        Reason::AlreadyResolved,
        Reason::StaleInputs,
        Reason::Malformed,
        Reason::BaseTruncated,
        Reason::RowErased,
        Reason::OutcomeUnknown,
    ];

    /// The stable name of this reason: snake_case, except the E2EE
    /// reasons, which keep the protocol's kebab-case names (`key-pending`,
    /// `space-pending`, `encrypted-text-merge-unsupported`,
    /// `merge-pending`).
    ///
    /// Like [`ErrorCode::as_str`], a durable contract: bindings expose it to
    /// JavaScript as `error.reason`, and the sync wire carries it by this
    /// name, so a peer that does not know a newer reason still decodes the
    /// error. Pinned by the `error_code_strings` integration test.
    pub const fn as_str(self) -> &'static str {
        match self {
            Reason::AuthorizationDenied => "authorization_denied",
            Reason::ClientClockTooFarAhead => "client_clock_too_far_ahead",
            Reason::SerializationConflict => "serialization_conflict",
            Reason::RowAlreadyDeleted => "row_already_deleted",
            Reason::RowAlreadyExists => "row_already_exists",
            Reason::RowNotDeleted => "row_not_deleted",
            Reason::MissingRequired => "missing_required",
            Reason::BranchMove => "branch_move",
            Reason::MissingChunks => "missing_chunks",
            Reason::PredecessorRejected => "predecessor_rejected",
            Reason::WriteDiscarded => "write_discarded",
            Reason::SchemaVersionNotDeployed => "schema_version_not_deployed",
            Reason::IdentityMismatch => "identity_mismatch",
            Reason::SchemaVersionUnsupported => "schema_version_unsupported",
            Reason::KeyPending => "key-pending",
            Reason::SpacePending => "space-pending",
            Reason::EncryptedTextMergeUnsupported => "encrypted-text-merge-unsupported",
            Reason::MergePending => "merge-pending",
            Reason::UnsupportedMergeFunction => "unsupported_merge_function",
            Reason::NoSuchPending => "no-such-pending",
            Reason::AlreadyResolved => "already-resolved",
            Reason::StaleInputs => "stale-inputs",
            Reason::Malformed => "malformed",
            Reason::BaseTruncated => "base_truncated",
            Reason::RowErased => "row_erased",
            Reason::OutcomeUnknown => "outcome_unknown",
        }
    }

    /// The reason named `name` by [`Reason::as_str`], if this build knows it.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.as_str() == name)
    }

    /// Whether a write was refused for the stored state of its row rather
    /// than for its arguments: its id is deleted or taken, it restores a
    /// live row, it would create a row without a required value (an upsert
    /// may create or patch), or it would move a row to another branch.
    pub(crate) const fn is_apply_time(self) -> bool {
        matches!(
            self,
            Reason::RowAlreadyDeleted
                | Reason::RowAlreadyExists
                | Reason::RowNotDeleted
                | Reason::MissingRequired
                | Reason::BranchMove
        )
    }
}

/// Stable API error code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub enum ErrorCode {
    /// Schema validation failed.
    Schema,
    /// Query validation or binding failed.
    Query,
    /// Write was rejected.
    WriteRejected,
    /// A serializable transaction's snapshot was invalidated.
    TransactionConflict,
    /// Storage failed.
    Storage,
    /// Protocol or local operation failed.
    Protocol,
    /// Local transport queue is full and the operation should be retried later.
    Backpressure,
    /// Requested observation is not locally available.
    NotObserved,
    /// Historical read must be evaluated by a complete-history server.
    HistoricalReadRequiresServer,
    /// An existing local store was written with a storage format this build
    /// does not read.
    UnsupportedStorageCodecs,
    /// The upstream serves another authority history than the one this
    /// store mirrors (its namespace differs): the server's store was
    /// recreated (a deleted data directory, a restarted in-memory server, a
    /// new environment behind the same URL), or it is another app's. This
    /// store's rows, watermarks and unsynced writes belong to the old
    /// history, so the link stops: nothing syncs with that server until the
    /// local store is reset (`deleteClientStorage()` in jazz-tools) or the
    /// old server is back.
    AuthorityChanged,
    /// This store was opened without the app's migrations (by a client that
    /// dropped them, such as React Native's relay before alpha.61), so it
    /// keeps a schema version's tables and columns under other names than
    /// its authority, which never confirmed them. Nothing it holds can sync
    /// with that authority: the store must be rebuilt (a React Native relay
    /// does that itself when it holds no unsynced writes), or reset with
    /// `deleteClientStorage()` in jazz-tools, which drops its unsynced writes.
    StoreOpenedWithoutMigrations,
    /// The database (or the runtime the call went through) is closing or
    /// closed: the call was refused, or a wait still pending was ended by
    /// the close. Writes already made are kept and sync on the next open.
    ///
    /// Local only: the sync wire carries it as [`ErrorCode::Storage`] (see
    /// `SyncMessage::Refused`), so peers that predate it decode it. Last, so
    /// every earlier variant keeps its postcard index.
    Closed,
}

impl ErrorCode {
    /// The stable, snake_case name of this code.
    ///
    /// This string is a durable contract: bindings expose it to JavaScript as
    /// `error.code`. Every spelling is written out here rather than derived
    /// from `Debug`, so renaming a variant cannot silently change it. The
    /// table is pinned by the `error_code_strings` integration test.
    pub const fn as_str(self) -> &'static str {
        match self {
            ErrorCode::Schema => "schema",
            ErrorCode::Query => "query",
            ErrorCode::WriteRejected => "write_rejected",
            ErrorCode::TransactionConflict => "transaction_conflict",
            ErrorCode::Storage => "storage",
            ErrorCode::Protocol => "protocol",
            ErrorCode::Backpressure => "backpressure",
            ErrorCode::NotObserved => "not_observed",
            ErrorCode::HistoricalReadRequiresServer => "historical_read_requires_server",
            ErrorCode::UnsupportedStorageCodecs => "unsupported_storage_codecs",
            ErrorCode::AuthorityChanged => "authority_changed",
            ErrorCode::StoreOpenedWithoutMigrations => "store_opened_without_migrations",
            ErrorCode::Closed => "closed",
        }
    }
}
