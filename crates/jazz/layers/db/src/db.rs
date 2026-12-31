//! The `Db` facade: Jazz's public database API over one SQLite connection.

#[cfg(feature = "sqlite")]
use crate::storage::DefaultConnection;
use crate::storage::SqlConnection;
use crate::storage::Storage;
use futures::future::LocalBoxFuture;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::task::{Poll, Waker};

use crate::ids::{AuthorSubject, GlobalPhysicalColumnId, GlobalPhysicalTableId, RowUuid};
use crate::protocol::{
    BranchSelector, BranchViewBase, LensOp, MigrationLens, ReadViewSourceSpec, ReadViewSpec,
};
use crate::query::Query;
use crate::records::{Value, ValueType};
use crate::schema::{JazzSchema, MergeStrategy};
use crate::storage::Cell as ValueRef;
use crate::storage::OptionalExtension;
use crate::storage::params_from_iter;
use crate::tools::OpenTransactionId;
use crate::tools::Operation;
use crate::tx::DurabilityTier;

pub use crate::options::{
    AsOf, DbConfig, DbIdentity, DeleteOptions, Error, ErrorCode, ExactWriteTarget, InsertOptions,
    Migrations, ReadOpts, ReadTier, Reason, RestoreOptions, RowIdSource, SeededRowIdSource,
    SessionClaims, UpdateOptions, UpsertOptions, WriteIdentity, WriteTarget, block_on,
};

use crate::compile::{
    Compiled, Ctx, Cut, CutKind, InsertedRows, Overlay as CutOverlay, Session, UnitInserts, View,
};
use crate::tools::{CmpOp, PolicyExpr};

#[path = "counting.rs"]
mod counting;
#[path = "cursor.rs"]
pub(crate) mod cursor;
#[path = "fanout.rs"]
mod fanout;
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub use crate::compile::{
    leave_out_past_column, set_hoist_pinned_policies, set_past_rows_once, take_compiled_again,
    take_past_forms,
};
pub use fanout::{FanoutStats, HeldRows};
#[cfg(any(test, feature = "testing"))]
pub use fanout::{
    fail_creator_lookups_for_test, fail_rechecks_for_test, fail_row_images_for_test,
    fail_session_fanout_for_test, set_correlation_filter_for_test, set_fanout_oracle_for_test,
    set_policy_pins_for_test,
};
#[path = "large_ops.rs"]
mod large_ops;
pub(crate) use large_ops::byte_splices;
pub use large_ops::{
    JsonSetEdit, LargeValueDeltaSplice, LargeValueStagingPolicy, LargeValueUpdate,
    LargeValueUpdatePage, LargeValueUpdateSplice, NOT_CHAR_BOUNDARY, StreamingMutationKind,
    StreamingValueUpload,
};
#[cfg(all(feature = "read-pool", not(target_arch = "wasm32")))]
#[path = "read_pool.rs"]
pub mod read_pool;
#[path = "sync.rs"]
pub(crate) mod sync;
pub use crate::current::CurrentVersion;
#[path = "text_marks.rs"]
mod text_marks;
#[path = "text_resolutions.rs"]
mod text_resolutions;
pub use sync::CellRef;
#[cfg(any(test, feature = "testing"))]
pub use sync::{
    FollowMemoStats, FollowReadHook, WriteConflict, follow_memo_stats_for_test,
    set_follow_memo_oracle_for_test, set_follow_read_hook_for_test,
};
pub use sync::{ORIGIN_ENTRY_RETENTION_MS, origin_node};
pub use text_marks::CellOrigin;
#[cfg(feature = "testing")]
pub use text_marks::{DecisionRecord, branch_key_for_test};
#[cfg(any(test, feature = "testing"))]
pub use text_marks::{copy_digest, decode_chain, inputs_digest};

#[cfg(feature = "e2ee-client")]
#[path = "e2ee_ledger.rs"]
pub(crate) mod e2ee_ledger;
#[path = "e2ee_query.rs"]
mod e2ee_query;
#[path = "e2ee_read.rs"]
mod e2ee_read;
#[path = "e2ee_write.rs"]
mod e2ee_write;
#[path = "purge.rs"]
mod purge;
#[path = "waiting_read.rs"]
mod waiting_read;
pub use waiting_read::{OpeningHold, WaitingAnswer, WaitingReader, WaitingRun};
#[path = "row_history.rs"]
pub(crate) mod row_history;
#[path = "shard.rs"]
pub mod shard;
pub use crate::names::LensEffects;
pub use crate::options::REMOTE_LINK_ATTEMPT_WINDOW;
/// The encryption stage a [`SyncMessage::EncryptionStage`] carries (see
/// [`Db::encryption_stage`] and [`Db::encryption_stages`]).
pub use crate::protocol::{EarlierEncryptionStage, EncryptionStage, EncryptionStages};
use crate::result_tree::{ResultNode, ResultRelation, ResultTree};
pub use crate::values::CurrentRow;
use crate::values::{
    AuthorKey, STATE_AS_SENT, STATE_DELETED, STATE_HISTORY_DROPPED, STATE_NO_CONTENT, STATE_PURGED,
    Schema, Sql, Table, author_key, cell_from_sql, column_from_sql, quote, storage, to_sql,
    unsupported,
};
pub use purge::DEFAULT_PURGE_HORIZON_MS;
#[cfg(any(test, feature = "testing"))]
pub use purge::purge_rows_walked_for_test;
use row_history::row_erased;
pub use row_history::{HistoryTruncation, RowErasure};
pub use sync::{
    AccessProof, Acting, AskedUpload, BuiltOn, CatalogueCell, CatalogueSchema, CatalogueUpdate,
    CatalogueVersion, Cell as SyncCell, CellDelta, CorpusReader, FirstLoad, FrameJoiner,
    HeldUploads, HiddenCurrent, Image, MAX_SEQ, MergeAnnotation, Outcome, PinnedRead, Pos,
    ReadSpan, RejectedTransaction, RelationSnapshot, RemoteLinkHint, SerializedReadResult,
    SettledUpload, Since, SubscriberId, SyncMessage, Transport, TransportError, TxName,
    UnreadableRow, UploadRefusal, UploadStatus, UploadVerdict, Upstream, WireBase, WireChunk,
    WireChunkRef, WireDelta, WireError, WireKind, WireOp, WirePull, WireTarget, WireTransport,
    WireTransportAdapter, WireWrite, decode_message, duplex, encode_frames, encode_frames_for_peer,
    validate_frame_batch_for_corpus,
};

#[cfg(feature = "e2ee-client")]
pub use sync::{HeldFor, HeldUpload};

/// Shape identity: equal for bindings of one query against one schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Shape([u8; 16]);

impl Shape {
    pub fn shape_id(&self) -> [u8; 16] {
        self.0
    }
}

/// Binding identity: the parameter values (and request claims) of one use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Binding([u8; 16]);

impl Binding {
    pub fn binding_id(&self) -> [u8; 16] {
        self.0
    }
}

/// A validated query plus its parameter binding. Compilation to SQL happens
/// per execution against the active schema, so handles survive schema
/// changes and the SQL statement cache carries the plan.
#[derive(Clone, Debug)]
pub struct PreparedQuery {
    query: Query,
    binding: BTreeMap<String, Value>,
    shape: Shape,
    binding_id: Binding,
    request_claims: Option<(AuthorSubject, BTreeMap<String, Value>)>,
    /// The schema view that prepared it; `None` follows the owner schema.
    schema: Option<Rc<Schema>>,
    /// What the encryption hooks keep of a query they rewrote.
    planned: Option<Rc<e2ee_query::Planned>>,
}

impl PreparedQuery {
    fn source_schema<'a>(&'a self, owner: &'a Rc<Schema>) -> &'a Rc<Schema> {
        self.schema.as_ref().unwrap_or(owner)
    }

    /// An unrelated requested subject does not replace the executing author's registry.
    fn fixed_claims_for(&self, author: AuthorSubject) -> Option<&BTreeMap<String, Value>> {
        self.request_claims
            .as_ref()
            .and_then(|(requested, claims)| (*requested == author).then_some(claims))
    }

    /// The same query with a different query text, under a shape of its
    /// own (`tag` names the change), so no plan cached for the original
    /// answers it.
    fn with_query(&self, query: Query, tag: &str) -> PreparedQuery {
        let shape =
            jazz_types::sha256::hash(format!("{:?}{tag}{query:?}", self.shape.0).as_bytes());
        PreparedQuery {
            query,
            shape: Shape(short(shape)),
            ..self.clone()
        }
    }

    /// The same query without its window (limit and offset).
    fn unwindowed(&self) -> PreparedQuery {
        let mut query = self.query.clone();
        query.limit = None;
        query.offset = 0;
        let shape = jazz_types::sha256::hash(format!("{:?}unwindowed", self.shape.0).as_bytes());
        PreparedQuery {
            query,
            shape: Shape(short(shape)),
            ..self.clone()
        }
    }

    /// The same query narrowed to rows `ids`.
    fn narrowed(&self, ids: &[RowUuid]) -> PreparedQuery {
        use crate::query::{Operand, Predicate};
        let mut query = self.query.clone();
        query.filters.push(Predicate::In(
            Operand::Column("id".to_owned()),
            ids.iter()
                .map(|id| Operand::Literal(Value::Uuid(id.0)))
                .collect(),
        ));
        let shape = jazz_types::sha256::hash(format!("{query:?}").as_bytes());
        PreparedQuery {
            query,
            shape: Shape(short(shape)),
            ..self.clone()
        }
    }

    /// A query built from parts of this one, already planned: prepared as
    /// this one was (its schema view and binding), without this one's
    /// encryption residual, which applies to its own rows. The parts taken
    /// are a gather's seed filters and step table, which are never
    /// encrypted: such a gather is refused when it is prepared.
    fn derived(&self, query: Query, tag: &str) -> PreparedQuery {
        PreparedQuery {
            planned: None,
            ..self.with_query(query, tag)
        }
    }

    /// The same query with its `clause`th gather seeded from rows `ids`
    /// instead of its seed filters: what the gather reaches from them.
    fn reseeded(&self, clause: usize, ids: &[[u8; 16]]) -> PreparedQuery {
        use crate::query::{Operand, Predicate};
        let mut query = self.query.clone();
        if let Some(seed) = query.reachable[clause].seed.as_mut() {
            seed.filters = vec![Predicate::In(
                Operand::Column("id".to_owned()),
                ids.iter()
                    .map(|id| Operand::Literal(Value::Uuid(uuid::Uuid::from_bytes(*id))))
                    .collect(),
            )];
        }
        self.with_query(query, "reseeded")
    }

    pub fn shape(&self) -> &Shape {
        &self.shape
    }

    pub fn binding(&self) -> &Binding {
        &self.binding_id
    }

    pub fn query(&self) -> &Query {
        &self.query
    }

    /// Evaluate claim operands with this request's claims for `author`.
    pub fn with_identity_claims(
        mut self,
        author: AuthorSubject,
        claims: BTreeMap<String, Value>,
    ) -> Self {
        let mut hasher = jazz_types::sha256::Hasher::new();
        hasher.update(&self.binding_id.0);
        hasher.update(format!("{author:?}{claims:?}").as_bytes());
        self.binding_id = Binding(short(hasher.finalize()));
        self.request_claims = Some((author, claims));
        self
    }
}

/// How many validated query shapes a db remembers before it starts over.
const VALIDATED_SHAPES_MAX: usize = 4096;

fn short(hash: jazz_types::sha256::Hash) -> [u8; 16] {
    hash.as_bytes()[..16].try_into().expect("16 bytes")
}

/// Whether `query` or one of its relations, nested ones too, reads a
/// window (a `limit` or an `offset`).
fn has_window(query: &Query) -> bool {
    fn arrays(list: &[crate::query::ArraySubquery]) -> bool {
        list.iter()
            .any(|array| array.limit.is_some() || array.offset > 0 || arrays(&array.nested_arrays))
    }
    query.limit.is_some() || query.offset > 0 || arrays(&query.array_subqueries)
}

/// Whether and where a root row falls in `query`'s ordered result
/// depends on that row's own version alone, policies aside: its filters
/// and order name root columns, and nothing reads other rows to admit it.
fn row_local(query: &Query) -> bool {
    use crate::query::{ArraySubqueryRequirement, JoinMode};
    query.joins.is_empty()
        && query.flat_join.is_none()
        && query.policy_branches.is_empty()
        && query.reachable.is_empty()
        && query.inherits.is_empty()
        && query.relation.is_none()
        && query.aggregate.is_none()
        && query
            .includes
            .iter()
            .all(|include| !include.require && include.join_mode == JoinMode::Holes)
        && query
            .array_subqueries
            .iter()
            .all(|array| array.requirement == ArraySubqueryRequirement::Optional)
}

/// Whether `policy` decides a row by that row and the session alone.
fn row_local_policy(policy: &PolicyExpr) -> bool {
    match policy {
        PolicyExpr::And(all) | PolicyExpr::Or(all) => all.iter().all(row_local_policy),
        PolicyExpr::Not(inner) => row_local_policy(inner),
        PolicyExpr::Cmp { .. }
        | PolicyExpr::SessionCmp { .. }
        | PolicyExpr::IsNull { .. }
        | PolicyExpr::SessionIsNull { .. }
        | PolicyExpr::IsNotNull { .. }
        | PolicyExpr::SessionIsNotNull { .. }
        | PolicyExpr::Contains { .. }
        | PolicyExpr::SessionContains { .. }
        | PolicyExpr::In { .. }
        | PolicyExpr::InList { .. }
        | PolicyExpr::SessionInList { .. }
        | PolicyExpr::True
        | PolicyExpr::False => true,
        // False outside a write check, so it reads nothing here.
        PolicyExpr::InsertedByThisTransaction => true,
        _ => false,
    }
}

/// Widen the window `[offset, offset + limit)` of a row-local read to hold
/// every row an overlay of `n` staged rows could bring into it (see
/// [`Store::recorded_window`]): each staged row shifts the rest by at most
/// one place, so the window grows by `n` past its end and by up to `n`
/// before its start.
fn widen(limit: &mut Option<usize>, offset: &mut usize, n: usize) {
    let before = (*offset).min(n);
    *offset -= before;
    if let Some(limit) = limit {
        *limit = limit.saturating_add(n).saturating_add(before);
    }
}

/// Result of a standalone write.
#[derive(Clone, Debug)]
pub struct WriteHandle {
    row: RowUuid,
    /// Where the row version this write left is.
    seq: Pos,
    /// The local seq of the commit that wrote it.
    tx: u64,
}

impl WriteHandle {
    pub fn row_uuid(&self) -> RowUuid {
        self.row
    }

    /// The commit sequence number of the row version this write left.
    pub fn mergeable_tx_id(&self) -> u64 {
        self.tx
    }

    /// The position of the row version this write left.
    pub fn version(&self) -> Pos {
        self.seq
    }

    /// Wait for the write at `tier`. A write is locally durable once the
    /// call that made it returns, so `Local` and `None` are met at once; an
    /// upstream tier is waited for with [`Db::wait_for_transaction`].
    pub async fn wait(&self, tier: DurabilityTier) -> Result<(), Error> {
        match tier {
            DurabilityTier::None | DurabilityTier::Local => Ok(()),
            DurabilityTier::Global => Err(Error::new(
                ErrorCode::Protocol,
                "a write handle cannot wait for Global durability: use \
                 Db::wait_for_transaction",
            )),
        }
    }
}

/// A committed transaction's sequence number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxReceipt(pub u64);

/// What [`Db::write_as_origin`] did.
#[derive(Debug)]
pub enum OriginWrite {
    /// It wrote, as the origin's commit.
    Written(WriteHandle),
    /// The origin's commit was already made here, or is known to the
    /// authority's servers: nothing was written again.
    Repeat,
}

/// What a store knows of a commit made as another writer's.
#[derive(Debug)]
pub(crate) enum OriginFate {
    Unseen,
    /// Made here, its upload not yet decided.
    Pending,
    Accepted,
    Rejected(Error),
}

impl From<TxReceipt> for u64 {
    fn from(receipt: TxReceipt) -> u64 {
        receipt.0
    }
}

/// One row newly visible to, or changed in, a subscription.
#[derive(Clone, Debug, PartialEq)]
pub struct SubscriptionOutputRow {
    pub row: CurrentRow,
    pub previous_index: Option<usize>,
    pub index: usize,
    /// For an updated row, each [`ReadOpts::splices`] column's change from
    /// the row's previous result, when both versions are still held and
    /// readable. A column left out changed in a way the reader takes whole.
    pub splices: Vec<(String, Vec<LargeValueDeltaSplice>)>,
}

impl std::ops::Deref for SubscriptionOutputRow {
    type Target = CurrentRow;

    fn deref(&self) -> &CurrentRow {
        &self.row
    }
}

/// One row that left a subscription.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovedRow {
    pub table: String,
    pub row_uuid: RowUuid,
    /// A flat join's joined source rows ([`CurrentRow::joined_rows`]).
    pub joined: Vec<crate::values::JoinedRow>,
    /// A flat join's root version (`CurrentRow::root_version`).
    pub version: Option<crate::values::SourceVersion>,
    /// A union read's arm ([`CurrentRow::union_arm`]).
    pub union_arm: Option<Arc<str>>,
    pub index: usize,
}

/// Subscription events, shaped like `crate::options::SubscriptionEvent`.
#[derive(Clone, Debug, PartialEq)]
pub enum SubscriptionEvent {
    Delta {
        reset: bool,
        publishable: bool,
        added: Vec<SubscriptionOutputRow>,
        updated: Vec<SubscriptionOutputRow>,
        removed: Vec<RemovedRow>,
        settled: bool,
        tier: DurabilityTier,
        /// A reset that stands for deltas the reader fell too far behind
        /// to be told one by one (see
        /// [`Db::set_subscription_backlog_limit`]): the current result,
        /// which supersedes them. Always `false` on other deltas.
        coalesced: bool,
        /// The rows the result leaves out because the client's encryption
        /// hooks could not open them (protocol §4.3), replacing the list
        /// the reader was told before: always set on an opening or a reset,
        /// and on a delta when the list changed (a key arrived, or a row
        /// became unreadable). `None`: unchanged. Empty without hooks.
        unreadable: Option<Arc<[UnreadableRow]>>,
    },
    /// The subscription ended with an error: `code` says what kind,
    /// `message` is the error's own message, `reason` the error as text
    /// (with its code).
    Rejected {
        code: ErrorCode,
        message: String,
        reason: String,
    },
    Closed,
}

/// A text merge that ran past its work budget: the write stood as sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeFallback {
    /// The table and column, by the names the merging schema has for
    /// them: on an authority, the stored names (`name~xxxxxx` for one a
    /// later schema version added).
    pub table: String,
    pub row: RowUuid,
    pub column: String,
    /// The longest of the three values merged, in bytes.
    pub bytes: usize,
}

/// The fallbacks a host has not taken yet: the first few, and a count of
/// the rest, so a host that never takes them holds no more.
#[derive(Default)]
struct MergeFallbacks {
    kept: Vec<MergeFallback>,
    dropped: u64,
}

impl MergeFallbacks {
    const KEPT: usize = 64;

    fn record(&mut self, fallback: MergeFallback) {
        if self.kept.len() < Self::KEPT {
            self.kept.push(fallback);
        } else {
            self.dropped += 1;
        }
    }
}

/// What a read observes: deletions and the branch view.
#[derive(Clone, Debug, Default)]
struct ReadSpec {
    include_deleted: bool,
    /// A replica's `ReadTier::Remote` read: its pending local versions
    /// (at `_clock >= 1<<52`) are left out, and a row they changed
    /// reads as its settled version, as the server lists it. Unlike a
    /// [`ReadSpec::cut`] it stays live.
    settled_only: bool,
    view: Option<View>,
    cut: Option<Cut>,
    /// The cut is a serializable transaction's snapshot: a cut that cannot
    /// be read is a conflict, which a retry at a newer snapshot resolves.
    in_transaction: bool,
    /// The upstream position the read observes (see
    /// [`Store::visible_read`]).
    position: Position,
    /// Columns whose changes updated rows carry as splices
    /// ([`ReadOpts::splices`]).
    splices: Vec<String>,
    /// A `LocalOnly` read: it answers from what the store holds and asks
    /// the upstream for nothing, not even missing merge inputs (E2EE §4.6).
    local_only: bool,
}

/// The upstream position a replica's read observes. Its upstream settles
/// each read apart (SPEC 8 §8.4), so its store can hold accepted versions
/// past the position a result is settled through; a read naming a position
/// reads as of it while the store does, plus this replica's own writes.
#[derive(Clone, Debug, Default, PartialEq)]
enum Position {
    /// The store's current state: an authority's read, a session's read
    /// served by this store, an internal one.
    #[default]
    Current,
    /// What the replica knows its upstream through (`known`): its own
    /// one-shot reads.
    Known,
    /// A one-shot read its upstream answered: as far as that answer's
    /// settle (or the connection's, when further), so the rows it fetched
    /// show even before the connection's position reaches them.
    At(sync::Pos),
    /// A live result's: the upstream read (by its key) it is a result of,
    /// as far as its own settle (or the connection's, when further).
    Remote(String),
}

impl ReadSpec {
    async fn of<Driver: SqlConnection + Send>(
        opts: &ReadOpts,
        inner: &Store<Driver>,
    ) -> Result<Self, Error> {
        let mut cut = None;
        let view = match &opts.read_view.source {
            ReadViewSourceSpec::Current => None,
            ReadViewSourceSpec::BranchView { head, base } => {
                let (base, base_cut) = match base {
                    None => (None, None),
                    Some(BranchViewBase::Current(base)) => (Some(base.clone()), None),
                    Some(BranchViewBase::Snapshot { branch, snapshot }) => (
                        Some(branch.clone()),
                        Some(inner.resolve_snapshot(snapshot).await?),
                    ),
                };
                Some(View {
                    head: head.clone(),
                    base,
                    base_cut,
                })
            }
            ReadViewSourceSpec::Snapshot { snapshot } => {
                cut = Some(inner.resolve_snapshot(snapshot).await?);
                None
            }
        };
        if opts.tier == ReadTier::Remote {
            inner.check_not_stranded()?;
        }
        if let Some(as_of) = opts.as_of {
            check_as_of_view(opts)?;
            // Only a store with the whole history answers a read of the past
            // (INV-TIME-4, INV-TIME-5): a client's is what it was sent. Its
            // one-shot read asks the server and then reads the answer at
            // the position it names ([`Db::all_serialized_query`]).
            if inner.client().is_some() {
                return Err(as_of_requires_server());
            }
            // Never past what this store has settled (INV-TIME-3).
            cut = Some(Cut::as_of(sync::Pos::at(
                as_of.position().min(inner.served_through()),
            )));
        }
        Ok(Self {
            include_deleted: opts.read_view.include_deleted,
            settled_only: inner.client().is_some() && opts.tier == ReadTier::Remote,
            view,
            cut,
            in_transaction: false,
            position: if inner.client().is_some() {
                Position::Known
            } else {
                Position::Current
            },
            splices: opts.splices.clone(),
            local_only: opts.tier == ReadTier::LocalOnly,
        })
    }

    /// Reads a frozen state: answered locally, never fetched.
    fn frozen(&self) -> bool {
        self.cut.is_some() || self.view.as_ref().is_some_and(|v| v.base_cut.is_some())
    }
}

/// Why a client's `as_of` read cannot be answered from its own store.
pub(crate) fn as_of_requires_server() -> Error {
    Error::new(
        ErrorCode::HistoricalReadRequiresServer,
        "A read as of a past time is answered by the server: a client holds only part of the \
         history. Read it with the Remote tier, not LocalOnly",
    )
}

/// The reads an `as_of` read is refused for in this version, by their view:
/// one through a snapshot or a frozen branch base is already a read of the
/// past.
pub(crate) fn check_as_of_view(opts: &ReadOpts) -> Result<(), Error> {
    if sync::frozen_view(&opts.read_view.source) {
        return Err(Error::new(
            ErrorCode::Query,
            "Reading as of a time through a snapshot or a frozen branch base is not supported \
             yet",
        ));
    }
    Ok(())
}

/// The reads an `as_of` read is refused for in this version, by their
/// query: `history.<table>` already lists the past.
pub(crate) fn check_as_of_query(query: &Query, opts: &ReadOpts) -> Result<(), Error> {
    if opts.as_of.is_none() {
        return Ok(());
    }
    if crate::schema::history::history_source_table(&query.table).is_some() {
        return Err(Error::new(
            ErrorCode::Query,
            format!(
                "Reading `{}` as of a time is not supported yet: it lists every version already",
                query.table
            ),
        ));
    }
    check_as_of_view(opts)
}

/// A live subscription. Dropping it ends the subscription.
pub struct SubscriptionStream<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    queue: fanout::Queue,
    dropped: Rc<std::cell::Cell<usize>>,
    /// A withheld opening, released as one reset of the current rows.
    gate: Option<sync::Gate>,
    /// Holds a withheld opening back after its gate opened, while the
    /// runtime above establishes what it left out
    /// ([`SubscriptionStream::hold_opening`]).
    hold: Option<Box<dyn OpeningHold>>,
    group: Weak<fanout::GroupSlot>,
    /// The remote read it follows: why the server refused it, once it
    /// has, is reported once and ends the stream.
    refused: Option<Rc<sync::ReadSignal>>,
    /// The remote attachment to release on drop.
    remote: Option<(
        Rc<Store<Driver>>,
        Query,
        BTreeMap<String, Value>,
        bool,
        ReadViewSourceSpec,
        sync::RemoteReach,
    )>,
}

impl<Driver: SqlConnection + Send> Drop for SubscriptionStream<Driver> {
    fn drop(&mut self) {
        self.dropped.set(self.dropped.get() + 1);
        if let Some((inner, query, binding, include_deleted, view, reach)) = self.remote.take() {
            inner.release_read(sync::ReadCleanup::Subscription {
                query: Box::new(query),
                binding,
                include_deleted,
                view,
                reach,
            });
        }
    }
}

impl<Driver: SqlConnection + Send> SubscriptionStream<Driver> {
    pub fn try_next_event(&mut self) -> Option<SubscriptionEvent> {
        let refused = self.refused.as_ref().and_then(|signal| {
            signal
                .refusal()
                .map(|error| (error.code, error.message.clone(), error.to_string()))
        });
        if let Some((code, message, reason)) = refused {
            self.refused = None;
            self.gate = None;
            self.hold = None;
            return Some(SubscriptionEvent::Rejected {
                code,
                message,
                reason,
            });
        }
        if let Some(gate) = &self.gate {
            if !gate.open() {
                return None;
            }
            // The opening lists rows whose large values are complete: while
            // their chunks may still arrive, it waits for them.
            let group = self.group.upgrade()?;
            if let Some(hold) = &mut self.hold {
                let unreadable = {
                    let published = group.published()?;
                    if gate.may_still_wait() && published.awaiting() {
                        return None;
                    }
                    Arc::clone(&published.unreadable)
                };
                // Asked with the group released: what it drives may re-run
                // the result (a key arrived), and the opening then lists
                // the result as it is.
                if hold.holds(&unreadable) {
                    return None;
                }
                self.hold = None;
            }
            let group = group.published()?;
            if gate.may_still_wait() && group.awaiting() {
                return None;
            }
            // Opened on an answer, or past its wait: either way it reports
            // what the read was last confirmed as (an outage leaves that
            // standing).
            let settled = gate.signal.confirmed();
            let global = settled && gate.signal.confirmed_globally();
            self.gate = None;
            self.queue.borrow_mut().clear();
            let mut event = fanout::opening(&group.rows, &group.unreadable);
            if let SubscriptionEvent::Delta {
                settled: flag,
                tier,
                ..
            } = &mut event
            {
                *flag = settled;
                if global {
                    *tier = DurabilityTier::Global;
                }
            }
            return Some(event);
        }
        let mut queue = self.queue.borrow_mut();
        if !queue.reset_due() {
            return queue.pop_front(None);
        }
        // A refresh can suspend with the group borrowed. Leave the reset due
        // until its complete row list is available.
        let group = self.group.upgrade();
        let group = group.as_ref().and_then(|group| group.published());
        queue.pop_front(
            group
                .as_ref()
                .map(|group| (group.rows.as_slice(), &group.unreadable)),
        )
    }

    /// Changed rows its undelivered deltas hold: at most its backlog limit
    /// ([`Db::set_subscription_backlog_limit`]), past which they coalesce.
    pub fn backlog_rows(&self) -> usize {
        self.queue.borrow().backlog_rows()
    }

    pub async fn close(self) -> Result<(), Error> {
        Ok(())
    }

    /// Deltas are produced synchronously by the committing call, so the
    /// next event is either queued now or there is none yet.
    pub async fn next_event(&mut self) -> Option<SubscriptionEvent> {
        self.try_next_event()
    }
}

/// What a store holds open between calls ([`Db::held_for_test`]).
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Held {
    /// A transaction handle's staged writes are applied, in a SQLite
    /// savepoint, for its next stage.
    pub overlay: bool,
    /// Transaction handles that are open (staged, not committed or rolled
    /// back).
    pub open_batches: usize,
    /// The connection is inside a SQLite transaction or savepoint.
    pub sqlite_transaction: bool,
}

#[cfg(any(test, feature = "testing"))]
impl Held {
    /// Nothing is held.
    pub fn is_nothing(&self) -> bool {
        *self == Self::default()
    }
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static DERIVED_BINDS: Cell<usize> = const { Cell::new(0) };
}

/// How many cells this thread bound from a descriptor its own edit derived
/// for the write in flight ([`Store::derived`]), trusted as built.
#[cfg(any(test, feature = "testing"))]
#[doc(hidden)]
pub fn derived_binds_for_test() -> usize {
    DERIVED_BINDS.with(Cell::get)
}

/// Test-visible runtime counters.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeStats {
    pub active_subscriptions: usize,
    pub active_prepared_shapes: usize,
    pub active_shape_params: usize,
}

// Data used by both database handles and the SQL execution path.

impl<Driver: SqlConnection + Send> Store<Driver> {
    #[track_caller]
    fn client(&self) -> Option<std::cell::Ref<'_, sync::Client>> {
        std::cell::Ref::filter_map(self.client.borrow(), Option::as_ref).ok()
    }

    #[track_caller]
    fn client_mut(&self) -> Option<std::cell::RefMut<'_, sync::Client>> {
        std::cell::RefMut::filter_map(self.client.borrow_mut(), Option::as_mut).ok()
    }

    fn names(&self) -> Rc<crate::names::Names> {
        self.names.borrow().clone()
    }
    fn admitted(&self) -> Rc<Vec<(crate::ids::SchemaVersionId, JazzSchema)>> {
        self.admitted.borrow().clone()
    }
    fn owner(&self) -> Rc<Schema> {
        self.owner.borrow().clone()
    }
    fn physical(&self) -> Rc<Schema> {
        self.physical.borrow().clone()
    }
}

/// Whether a read decodes its rows' projected cells.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decode {
    Cells,
    Nothing,
}

/// Large-value nodes one tick may reclaim.
const RECLAIM_NODES_PER_TICK: usize = 256;

/// The first and longest waits (ms) before a creator index step that did
/// not complete is tried again ([`Store::claim_creator_step`]).
const CREATOR_RETRY_MS: (i64, i64) = (1_000, 60_000);

/// Leaves one tick may move to, or delete from, the chunk store.
const CHUNK_STORE_NODES_PER_TICK: usize = 256;

/// [`Db::take_chunk_io`] or [`Db::finish_chunk_io`] on a store whose tick
/// runs its chunk I/O itself.
fn not_host_run() -> Error {
    Error::new(
        ErrorCode::Protocol,
        "chunk I/O: this store runs its chunk I/O itself; open it with DbConfig::with_host_chunk_io to run it from the host",
    )
}

/// File store settings.
#[derive(Clone, Copy, Debug)]
pub struct FileOptions {
    /// `synchronous = FULL` (every commit survives power loss) instead of
    /// `NORMAL` (WAL stays consistent; the newest commits may be lost on
    /// power loss, never on a process crash). `NORMAL` is the default.
    pub synchronous_full: bool,
    /// Page cache bound per connection, in KiB.
    pub cache_kib: u64,
    /// SQLite VFS the file lives on (`None`: the platform default). Browser
    /// builds register theirs (IndexedDB) before opening.
    pub vfs: Option<&'static str>,
    pub journal: Journal,
    /// Page size a new file is created with (`None`: SQLite's default). A
    /// file that exists keeps the size it was created with.
    pub page_size: Option<u32>,
}

/// How the file journals its commits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Journal {
    /// Write-ahead log: readers never block the writer.
    #[default]
    Wal,
    /// Rollback journal, for VFSes without shared memory. The page
    /// cache never spills mid-transaction, so the large-value reader
    /// connection sees only committed pages even when the VFS's locks are
    /// no-ops.
    Rollback,
    /// Journal kept in memory and no syncs, for VFSes that persist whole
    /// commits themselves (IndexedDB). A crash can lose the newest commits,
    /// never tear one.
    Memory,
}

impl Default for FileOptions {
    fn default() -> Self {
        Self {
            synchronous_full: false,
            cache_kib: 8 * 1024,
            vfs: None,
            journal: Journal::Wal,
            page_size: None,
        }
    }
}

/// A callback can poll multiple writes on its scoped handle while the outer
/// operation holds the store lease. Serialize those writes with each other.
struct OriginWriteContext {
    key: Cell<Option<([u8; 16], u64)>>,
    operation: futures::lock::Mutex<()>,
}

/// Jazz's `Db` over SQLite.
pub struct Db<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    inner: Rc<Store<Driver>>,
    /// `Some` for a schema-view handle: operations run under this schema.
    view: Option<Rc<Schema>>,
    /// On a host-run chunk store: a read that waits on offloaded nodes
    /// returns the missing-chunks error at once, leaving them wanted for
    /// the host's fetch lane, instead of fetching them on this thread
    /// ([`Self::deferring_chunk_fetches`]).
    defer_fetches: bool,
    /// Only the temporary handle passed to an origin write owns its attribution.
    origin: Option<OriginWriteContext>,
}

/// A session a write is checked as: its author and the claims it was
/// admitted with, when its host passed them with the write
/// ([`WriteIdentity::SessionWithClaims`]). Without, the claims last bound to
/// the author apply ([`Db::set_identity_claims`]), which one account's
/// concurrent sessions with different claims share: a host serving such
/// sessions passes each one's own.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Principal {
    pub(crate) author: AuthorSubject,
    pub(crate) claims: Option<Arc<BTreeMap<String, Value>>>,
}

impl Principal {
    /// `author`, with the claims bound to it.
    pub(crate) fn registered(author: AuthorSubject) -> Self {
        Principal {
            author,
            claims: None,
        }
    }
}

#[derive(Clone)]
pub(crate) enum Who {
    /// Client-local optimistic staging: no local policy check (the
    /// authority decides on upload).
    Local,
    /// A trusted session identity: policies apply now.
    Session(Principal),
    /// Unchecked like `Local` (the database identity stays the policy
    /// subject), with this author as the write's provenance.
    Attributed(AuthorSubject),
}

/// How long a LocalFirst read's first load waits for a relay's upstream
/// (`firstLoadRemoteWaitMs`), as a non-durable foreground tells its relay.
/// A zero wait is `FirstLoad::Deliver`: no wait at all.
fn first_load_wait(tier: ReadTier, first_load: &FirstLoad) -> Option<u64> {
    match (tier, first_load) {
        (ReadTier::LocalFirst, FirstLoad::WaitForRemote { timeout_ms }) if *timeout_ms > 0 => {
            Some(*timeout_ms)
        }
        _ => None,
    }
}

fn who(identity: WriteIdentity) -> Who {
    match identity {
        WriteIdentity::Session(author, claims) if author != AuthorSubject::SYSTEM => {
            Who::Session(Principal {
                author,
                claims: Some(claims),
            })
        }
        WriteIdentity::Attribution(author) if author != AuthorSubject::SYSTEM => {
            Who::Attributed(author)
        }
        _ => Who::Local,
    }
}

#[derive(Default)]
pub(crate) struct AuthorCodes {
    codes: HashMap<AuthorKey, i64>,
    parts: HashMap<i64, AuthorKey>,
    /// Codes found or interned inside an open transaction, with the
    /// connection's rollback count then: one holds until a rollback, which
    /// may have undone it. A sync batch interns a code per new author and
    /// then finds it for every row that author wrote.
    uncommitted: HashMap<AuthorKey, (i64, u64)>,
}

/// Who wrote a row version, and when (Unix ms).
#[derive(Clone)]
pub(crate) struct Stamp {
    at: i64,
    /// The author's interned code in `_jazz_authors`.
    author: i64,
}

impl Stamp {
    fn created(&self) -> [(&'static str, Sql); 2] {
        [
            ("$createdAt", Sql::Integer(self.at)),
            ("$createdBy", Sql::Integer(self.author)),
        ]
    }

    fn updated(&self) -> [(&'static str, Sql); 2] {
        [
            ("$updatedAt", Sql::Integer(self.at)),
            ("$updatedBy", Sql::Integer(self.author)),
        ]
    }
}

/// Rows whose parent cells one batched statement reads
/// ([`Store::relation_parents`]): their ids bind as one JSON array of
/// about 35 bytes each, well under Durable Object SQLite's 2 MiB string.
const BATCH_IDS: usize = 4096;

/// At most how many bytes of parent values one batched relation statement
/// binds ([`Store::relation_level`]), as one JSON array: well under
/// Durable Object SQLite's 2 MiB string.
const BATCH_BYTES: usize = 256 * 1024;

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static BATCH_LIMITS: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((BATCH_IDS, BATCH_BYTES)) };
}

/// [`BATCH_IDS`] and [`BATCH_BYTES`], or smaller in tests that cross them.
fn batch_limits() -> (usize, usize) {
    #[cfg(any(test, feature = "testing"))]
    {
        BATCH_LIMITS.with(std::cell::Cell::get)
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        (BATCH_IDS, BATCH_BYTES)
    }
}

/// Tests only: split batched relation reads at `ids` rows per parent-cell
/// read and `bytes` of bound parent values per children read, on this
/// thread; `None` restores the defaults.
#[cfg(any(test, feature = "testing"))]
pub fn set_relation_batch_limits_for_test(limits: Option<(usize, usize)>) {
    BATCH_LIMITS.with(|cell| cell.set(limits.unwrap_or((BATCH_IDS, BATCH_BYTES))));
}

/// The length of `value` as an item of [`crate::compile::json_list`]'s
/// array; `None` when it has no exact JSON form.
fn json_item_len(value: &Sql) -> Option<usize> {
    match value {
        Sql::Null => Some(4),
        Sql::Blob(bytes) => Some(2 * bytes.len() + 2),
        Sql::Integer(n) => Some(n.to_string().len()),
        Sql::Text(text) => serde_json::to_string(std::str::from_utf8(text).ok()?)
            .ok()
            .map(|json| json.len()),
        Sql::Real(_) => None,
    }
}

/// One read's nesting of its relations ([`Store::nest`]), shared by every
/// level it nests: one read, as one identity, through one view and cut.
/// A level reads each distinct parent value once ([`Store::relation_level`]);
/// where it reads per parent value, the run builds each relation's SQL once
/// and rebinds only the parent.
///
/// It lives for one call and dies with it, so nothing it holds outlives the
/// read: relations are keyed by address, valid while the run borrows the
/// query that owns them.
struct RelationRun<'q> {
    namespace: Option<[u8; 16]>,
    owner: Rc<Schema>,
    prepared: &'q PreparedQuery,
    read: &'q ReadSpec,
    sessions: (Option<Session>, Session),
    /// Per relation and parent shape (an array of references or a scalar):
    /// its compiled children and the parameter holding the parent.
    sql: HashMap<(*const crate::query::ArraySubquery, bool), (Compiled, usize)>,
    /// Whether to nest a level's rows with one statement per relation
    /// ([`Store::nest_level`]) rather than per row (always, outside tests
    /// that compare the two).
    batch: bool,
    /// A live result's relation statements, kept across its runs
    /// ([`Store::nest_relations_kept`]); `None` for any other read.
    kept: Option<&'q mut RelationPlans>,
    /// The relation columns from the root down to the level being nested:
    /// with the relation's own column, what names its kept statement.
    path: Vec<String>,
}

/// A live result's compiled relation statements, kept across its runs: a
/// re-run (or a later chunk of parents) rebinds only the parents' list
/// instead of compiling the relation again. Keyed by the relation's path
/// from the root (one result's query names one relation per path), its
/// parents' shape and whether they bind as blobs; `None` where the
/// children are too wide to batch.
///
/// A statement is compiled from the schema, the reader's sessions, the
/// relation and the store's enum tags; it is kept only while all of them
/// are as they were ([`PlanStamp`]).
#[derive(Default)]
pub(crate) struct RelationPlans {
    stamp: Option<PlanStamp>,
    by: HashMap<(String, bool, bool), Option<(Compiled, usize)>>,
    /// Statements reused (for [`FanoutStats::kept_plans`]).
    hits: u64,
}

impl RelationPlans {
    /// Drop every kept statement (the result's schema or claims changed).
    fn clear(&mut self) {
        self.stamp = None;
        self.by.clear();
    }
}

/// What a kept statement was compiled under. The schema is held, not just
/// its address, so a schema built later cannot pass for it.
pub(crate) struct PlanStamp {
    namespace: Option<[u8; 16]>,
    schema: Rc<Schema>,
    sessions: (Option<Session>, Session),
    withheld: Rc<BTreeSet<String>>,
    withheld_positioned: bool,
    settled_only: bool,
    include_deleted: bool,
    history_origin: Option<[u8; 16]>,
    tags: u64,
}

/// What a statement compiled now would be compiled under
/// ([`Store::plan_inputs`]): compared with a kept [`PlanStamp`] where it
/// stands, and copied into one only when they differ.
struct PlanInputs<'a> {
    namespace: Option<[u8; 16]>,
    schema: Rc<Schema>,
    sessions: &'a (Option<Session>, Session),
    withheld: Rc<BTreeSet<String>>,
    withheld_positioned: bool,
    settled_only: bool,
    include_deleted: bool,
    history_origin: Option<[u8; 16]>,
    tags: u64,
}

impl PlanStamp {
    fn holds(&self, now: &PlanInputs<'_>) -> bool {
        Rc::ptr_eq(&self.schema, &now.schema)
            && self.namespace == now.namespace
            && same_sessions(&self.sessions, now.sessions)
            && (Rc::ptr_eq(&self.withheld, &now.withheld) || self.withheld == now.withheld)
            && self.withheld_positioned == now.withheld_positioned
            && self.settled_only == now.settled_only
            && self.include_deleted == now.include_deleted
            && self.history_origin == now.history_origin
            && self.tags == now.tags
    }

    /// Whether the statements kept under `kept` are still what `now`
    /// compiles. If not, `kept` becomes `now`'s stamp and the caller drops
    /// its statements.
    fn keep(kept: &mut Option<PlanStamp>, now: &PlanInputs<'_>) -> bool {
        if kept.as_ref().is_some_and(|kept| kept.holds(now)) {
            return true;
        }
        *kept = Some(PlanStamp {
            namespace: now.namespace,
            schema: now.schema.clone(),
            sessions: now.sessions.clone(),
            withheld: now.withheld.clone(),
            withheld_positioned: now.withheld_positioned,
            settled_only: now.settled_only,
            include_deleted: now.include_deleted,
            history_origin: now.history_origin,
            tags: now.tags,
        });
        false
    }
}

/// Whether two reads authorize as the same identity with the same claims:
/// what a compiled read binds of its sessions.
fn same_sessions(a: &(Option<Session>, Session), b: &(Option<Session>, Session)) -> bool {
    let same = |a: &Session, b: &Session| {
        a.system == b.system
            && a.issuer == b.issuer
            && a.subject == b.subject
            && a.account == b.account
            && a.claims == b.claims
    };
    match (&a.0, &b.0) {
        (None, None) => {}
        (Some(x), Some(y)) if same(x, y) => {}
        _ => return false,
    }
    same(&a.1, &b.1)
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static PLAN_ORACLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether every kept statement is compared with one compiled afresh.
fn plan_oracle() -> bool {
    #[cfg(any(test, feature = "testing"))]
    {
        PLAN_ORACLE.with(std::cell::Cell::get)
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        false
    }
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static FAIL_CREATOR_REFRESHES: Cell<u32> = const { Cell::new(0) };
}

/// Tests only: make the next `n` recomputations of the missing creator
/// indexes on this thread fail, as a failed read of the catalogue would.
#[cfg(any(test, feature = "testing"))]
pub fn fail_creator_refreshes_for_test(n: u32) {
    FAIL_CREATOR_REFRESHES.with(|cell| cell.set(n));
}

/// Tests only: compare every kept statement (a relation's or a re-check's)
/// with one compiled afresh, on this thread, and panic where they differ.
#[cfg(any(test, feature = "testing"))]
pub fn set_plan_oracle_for_test(on: bool) {
    PLAN_ORACLE.with(|cell| cell.set(on));
}

/// Whether two compiles of one read are the same statement.
fn same_compiled(a: &Compiled, b: &Compiled) -> bool {
    a.sql == b.sql
        && a.params == b.params
        && a.tables == b.tables
        && a.aggregate == b.aggregate
        && a.joined == b.joined
        && a.versioned == b.versioned
        && a.union == b.union
        && a.writer == b.writer
        && a.partial == b.partial
        && a.projection.len() == b.projection.len()
        && a.projection.iter().zip(&b.projection).all(|(x, y)| {
            x.0 == y.0
                && x.1 == y.1
                // An enum cell's tags are the store's own entry for the
                // stored column (`TagRegistry::column`), which every
                // compile under one schema hands out: the same column is
                // the same `Rc`, and equal tags in another one would be
                // another column's.
                && match (&x.2, &y.2) {
                    (None, None) => true,
                    (Some(p), Some(q)) => Rc::ptr_eq(p, q),
                    _ => false,
                }
        })
}

impl<'q> RelationRun<'q> {
    fn new<Driver: SqlConnection + Send>(
        inner: &Store<Driver>,
        prepared: &'q PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &'q ReadSpec,
        namespace: Option<[u8; 16]>,
    ) -> Self {
        Self {
            namespace,
            prepared,
            read,
            owner: inner.owner(),
            sessions: inner.read_sessions(prepared, identity),
            sql: HashMap::new(),
            batch: relation_batch(),
            kept: None,
            path: Vec::new(),
        }
    }

    fn ctx<'a, Driver: SqlConnection + Send>(&'a self, inner: &'a Store<Driver>) -> Ctx<'a> {
        let (policy, claims) = &self.sessions;
        inner.read_ctx(
            &self.owner,
            self.prepared,
            policy.as_ref(),
            claims,
            self.read,
            self.namespace,
        )
    }
}

/// A bound parent value as a map key: equal keys bind equal SQL values.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum ParentKey {
    Null,
    Integer(i64),
    Real(u64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

impl ParentKey {
    fn of(value: &Sql) -> Self {
        match value {
            Sql::Null => Self::Null,
            Sql::Integer(v) => Self::Integer(*v),
            Sql::Real(v) => Self::Real(v.to_bits()),
            Sql::Text(v) => Self::Text(v.clone()),
            Sql::Blob(v) => Self::Blob(v.clone()),
        }
    }
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static RELATION_BATCH: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

/// Whether relation nesting reads a level's rows with one statement per
/// relation.
fn relation_batch() -> bool {
    #[cfg(any(test, feature = "testing"))]
    {
        RELATION_BATCH.with(std::cell::Cell::get)
    }
    #[cfg(not(any(test, feature = "testing")))]
    {
        true
    }
}

/// Tests only: nest relations one parent row at a time (`false`), on this
/// thread, to compare with the batched path.
#[cfg(any(test, feature = "testing"))]
pub fn set_relation_batch_for_test(batch: bool) {
    RELATION_BATCH.with(|cell| cell.set(batch));
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static VM_STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Tests only: the SQLite virtual-machine steps this thread's query
/// statements have run since the last call, then zero. Steps grow with the
/// rows a statement visits, so a test can bound a read's work by the rows
/// it returns rather than by the rows the store holds.
#[cfg(any(test, feature = "testing"))]
pub fn take_vm_steps_for_test() -> u64 {
    VM_STEPS.with(|cell| cell.replace(0))
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static QUERY_STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Tests only: the row-reading query statements (roots and relation
/// children, not parent-cell reads) this thread has run since the last
/// call, then zero, so a test can tell a level read in one statement from
/// one read per parent.
#[cfg(any(test, feature = "testing"))]
pub fn take_query_statements_for_test() -> u64 {
    QUERY_STATEMENTS.with(|cell| cell.replace(0))
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static CHECK_VM_STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Tests only: the SQLite virtual-machine steps this thread's policy check
/// statements have run since the last call, then zero: the work a write's
/// checks did, which grows with the rows they visit.
#[cfg(any(test, feature = "testing"))]
pub fn take_check_vm_steps_for_test() -> u64 {
    CHECK_VM_STEPS.with(|cell| cell.replace(0))
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Tests only: how many statements this thread prepared since the last
/// call, then zero.
#[cfg(any(test, feature = "testing"))]
pub fn take_statements_for_test() -> u64 {
    STATEMENTS.with(|n| n.replace(0))
}

#[cfg(any(test, feature = "testing"))]
thread_local! {
    static SCHEMA_READS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    static SCHEMA_PRAGMAS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Tests: note that `sql` is about to run, keeping it when it reads
/// `sqlite_master`. SQLite has no index on that table, so each such
/// statement visits every schema object; a Durable Object bills each row.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn note_statement_for_test(sql: &str) {
    STATEMENTS.with(|n| n.set(n.get() + 1));
    if sql.contains("sqlite_master") {
        let _ = SCHEMA_READS.try_with(|reads| reads.borrow_mut().push(sql.to_owned()));
    }
    if sql.contains("FROM pragma_") {
        let _ = SCHEMA_PRAGMAS.try_with(|n| n.set(n.get() + 1));
    }
}

/// Tests only: how many schema pragmas ([`crate::schema_objects`]) this
/// thread prepared since the last call. They read no stored row: a
/// Durable Object bills only the rows each returns (0 or 1 for a name).
#[cfg(any(test, feature = "testing"))]
pub fn take_schema_pragmas_for_test() -> usize {
    SCHEMA_PRAGMAS.with(|n| n.replace(0))
}

/// Tests only: the statements reading `sqlite_master` that this thread
/// prepared since the last call, then none. Each one visits every row of
/// `sqlite_master`, so a test can bound the schema rows an operation reads
/// by the number of statements, whatever the schema's size.
#[cfg(any(test, feature = "testing"))]
pub fn take_schema_reads_for_test() -> Vec<String> {
    SCHEMA_READS.with(|reads| std::mem::take(&mut *reads.borrow_mut()))
}

/// The application tables a store holds, by their stored columns.
async fn stored_schema<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    jazz: &JazzSchema,
    names: &BTreeSet<String>,
    triggers: &[crate::schema_objects::Trigger],
) -> Result<Schema, Error> {
    let mut tables = BTreeMap::new();
    let large = crate::large::stored_large_columns(triggers, names)?;
    for name in names {
        let columns: Vec<String> = (async {
            let mut statement =
                conn.prepare(&format!("PRAGMA table_info({})", quote(name)), false)?;
            {
                statement
                    .query_map([], |row| row.get(1))
                    .await?
                    .collect::<_>()
                    .await
            }
        })
        .await
        .map_err(storage)?;
        if columns.is_empty() {
            return Err(Error::new(
                ErrorCode::Storage,
                format!("Jazz catalogue references missing table {name}"),
            ));
        }
        let columns = columns
            .into_iter()
            .filter(|column| {
                !jazz_model::model::public_schema_convert::RESERVED_ROW_COLUMNS
                    .contains(&column.as_str())
            })
            .collect();
        let mut table = Table::stored_only(name.clone(), columns);
        // A large-capable column is one the large-value refcount triggers
        // watch (`large::triggers`): its kind comes from the schemas unioned
        // in.
        let large = large.get(name);
        for column in &mut table.columns {
            if large.is_some_and(|large| large.contains(&column.stored)) {
                column.ty = ValueType::Nullable(Box::new(ValueType::String));
            }
        }
        tables.insert(name.clone(), table);
    }
    Ok(Schema {
        tables,
        jazz: jazz.clone(),
        version: jazz.version_id(),
        policies_from: None,
        bundle: None,
        stored_names: false,
    })
}

/// Each column of stored table `table` that its DDL gives a default, as
/// the default's SQL text.
async fn ddl_defaults<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    table: &str,
) -> Result<BTreeMap<String, String>, Error> {
    let mut statement = conn
        .prepare(&format!("PRAGMA table_info({})", quote(table)), false)
        .map_err(storage)?;
    let mut rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, Option<String>>(4)?))
        })
        .await
        .map_err(storage)?;
    let mut defaults = BTreeMap::new();
    while let Some(row) = rows.next().await {
        if let (column, Some(default)) = row.map_err(storage)? {
            defaults.insert(column, default);
        }
    }
    Ok(defaults)
}

/// The value of a DDL default's SQL text. It is this store's own DDL, as
/// `Schema::union` and `Table::ddl` wrote it: a literal.
async fn ddl_literal<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    literal: &str,
) -> Result<Sql, Error> {
    conn.query_row(&format!("SELECT {literal}"), [], |row| row.get::<_, Sql>(0))
        .await
        .map_err(storage)
}

/// Whether an upstream's default `value` can be column `column`'s: of its
/// type, or, for an enum column (or a nullable one, or an array of them),
/// its variants' names. Never a large value: it would name the upstream's
/// chunks.
fn default_fits(column: &crate::values::Column, value: &Value) -> bool {
    fn names_variants(variants: &[String], ty: &ValueType, value: &Value) -> bool {
        match (ty, value) {
            (ValueType::Nullable(_), Value::Nullable(None)) => true,
            (ValueType::Nullable(inner), Value::Nullable(Some(value))) => {
                names_variants(variants, inner, value)
            }
            (ValueType::Array(inner), Value::Array(items)) => items
                .iter()
                .all(|item| names_variants(variants, inner, item)),
            (ValueType::Nullable(_) | ValueType::Array(_), _) => false,
            (_, Value::String(name)) => variants.iter().any(|variant| variant == name),
            _ => false,
        }
    }
    fn large(value: &Value) -> bool {
        match value {
            Value::Large(_) => true,
            Value::Nullable(Some(value)) => large(value),
            Value::Array(items) | Value::Tuple(items) => items.iter().any(large),
            _ => false,
        }
    }
    if large(value) {
        return false;
    }
    match &column.variants {
        Some(variants) => names_variants(variants, &column.ty, value),
        None => value.check_type(&column.ty).is_ok(),
    }
}

/// What a lens gives as a column's null default, as a cell (an enum's
/// variants by name), if the column can have one.
fn null_default_cell(
    table: &Table,
    column: &crate::values::Column,
    default: &Value,
) -> Result<Sql, Error> {
    let what = || format!("{}.{}", table.name, column.name);
    let kind = if table.branch_by.contains(&column.name) {
        Some("branch column")
    } else if column.merge != crate::schema::MergeStrategy::Lww {
        Some("merging column (a counter, g-set or merged text)")
    } else {
        None
    };
    if let Some(kind) = kind {
        return Err(unsupported(format!("making {kind} {} required", what())));
    }
    let mut default = default;
    while let Value::Nullable(Some(inner)) = default {
        default = inner;
    }
    let bad = |why: &str| schema_error(format!("the default for a null in {} {why}", what()));
    let mut required = column.clone();
    while let ValueType::Nullable(inner) = &required.ty {
        required.ty = (**inner).clone();
    }
    if matches!(default, Value::Nullable(None)) {
        return Err(bad("must not itself be null"));
    }
    if !default_fits(&required, default) {
        return Err(bad("is not a value of the column"));
    }
    let cell = crate::values::to_sql(default)?.ok_or_else(|| bad("must not be NaN"))?;
    // It is part of the statements and indexes that read the column.
    if let Sql::Text(bytes) | Sql::Blob(bytes) = &cell
        && bytes.len() > crate::large::inline_max(&required)
    {
        return Err(bad("is too long"));
    }
    if let Sql::Text(bytes) = &cell
        && bytes.contains(&0)
    {
        return Err(bad("must not contain a NUL character"));
    }
    Ok(cell)
}

/// A column's null default can't be changed once a version reads by one.
fn other_null_default(table: &Table, column: &crate::values::Column) -> Error {
    schema_error(format!(
        "{}.{} already reads a null as another default in the version this migration starts from; use that default",
        table.name, column.name
    ))
}

/// Run a script of statements one at a time. SQLite's statement length
/// limit applies to the whole text handed to one prepare, and schema DDL
/// outgrows Durable Object SQLite's 100 KB.
pub(crate) async fn execute_script<Driver: SqlConnection + Send>(
    conn: &Storage<Driver>,
    script: &str,
) -> Result<(), Error> {
    // One transaction for the whole script: outside one, every statement
    // commits (and syncs the file) alone, and a schema of a few hundred
    // tables then paid a durable commit per table, index and trigger when
    // its store opened. It also leaves no half-created schema behind.
    conn.scope("jazz_ddl", async |conn| {
        if script.contains('\0') {
            return Err(Error::new(ErrorCode::Storage, "NUL in SQL"));
        }
        conn.execute_schema_script(script).await.map_err(storage)
    })
    .await
}

pub(crate) fn rejected(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::WriteRejected, message)
}

/// A write rejected for `reason`.
fn rejected_for(reason: Reason, message: impl Into<String>) -> Error {
    Error::with_reason(ErrorCode::WriteRejected, reason, message)
}

/// What Jazz's account registry tells of an account: the checks beside the
/// account tables' policies need its founder (E2EE protocol R5, R6), which
/// no policy can read.
pub trait AccountRegistryView<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
>
{
    /// Whether `account` was founded by a device-account identity; `None`
    /// when the registry holds no identity of it. Read on the store's own
    /// connection inside the write's transaction. A second connection to
    /// a shared in-memory database is locked out while the store writes.
    fn founded_by_device_account<'a>(
        &'a self,
        store: &'a Storage<Driver>,
        account: jazz_types::account_registry::AccountId,
    ) -> LocalBoxFuture<'a, Result<Option<bool>, String>>;

    /// Whether `account` was founded by a device-account identity for another
    /// audience than the app's own, whose accounts an encrypting app does
    /// not serve: with no record of which namespace founded it, such an
    /// account's kind (E2EE protocol R6) and reset rights (R5) cannot be
    /// told, so no account record is accepted for it. False by default.
    /// Reads on the same connection as [`Self::founded_by_device_account`].
    fn founded_for_another_audience<'a>(
        &'a self,
        _store: &'a Storage<Driver>,
        _account: jazz_types::account_registry::AccountId,
    ) -> LocalBoxFuture<'a, Result<bool, String>> {
        Box::pin(async { Ok(false) })
    }
}

/// A write that would change or remove a row of a system table, which no
/// writer may do (`verb` is "updated" or "deleted").
/// Whether the policies governing `table` under `policies` name a DELETE
/// rule other than `false`.
fn derives_delete(policies: &Schema, table: &Table) -> bool {
    let governing = match policies.policies_from.as_deref() {
        Some(current) => current.by_stored(&table.stored),
        None => Some(table),
    };
    governing
        .and_then(|table| table.policy(Operation::Delete))
        .is_some_and(|policy| *policy != PolicyExpr::False)
}

fn system_row_immutable(table: &str, verb: &str) -> Error {
    rejected(format!(
        "rows of `{table}` are never {verb}: it is one of Jazz's system tables"
    ))
}

/// A new row (or restored content) without a value for a required column.
fn missing_required(table: &str, column: &str) -> Error {
    rejected_for(
        Reason::MissingRequired,
        format!("missing required field `{column}` in `{table}`"),
    )
}

/// A write to (or an insert reusing the id of) a deleted row.
fn row_already_deleted(row: RowUuid) -> Error {
    rejected_for(
        Reason::RowAlreadyDeleted,
        format!("row already deleted: {}", row.0),
    )
}

/// A restore of a live row.
fn row_not_deleted(row: RowUuid) -> Error {
    rejected_for(Reason::RowNotDeleted, format!("row not deleted: {}", row.0))
}

/// An insert reusing a live row's id.
fn row_already_exists(row: RowUuid) -> Error {
    rejected_for(
        Reason::RowAlreadyExists,
        format!("encoding error: object already exists: {}", row.0),
    )
}

/// Where a write's cells come from. Only values a write authors are checked
/// against their column's JSON Schema. Values it carries from the store (a
/// branch move, a copy-on-write) were accepted under the schema of their
/// time and are not new writes: schemas evolve through migrations and
/// lenses, and carrying a row never fails on a schema tightened since.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cells {
    Authored,
    Carried,
}

/// [`Store::as_sent`]: per row version (stored table, row, branch key) and
/// stored column, a merged write's value as sent and its bound cell.
type AsSent = BTreeMap<(String, RowUuid, Vec<u8>), BTreeMap<String, Option<(Value, Sql)>>>;

/// A mergeable commit that would move a row to another branch.
fn branch_move() -> Error {
    Error::with_reason(
        ErrorCode::Schema,
        Reason::BranchMove,
        "invalid mergeable commit: branch column does not match exact branch key",
    )
}

impl Error {
    /// Whether a write was refused for the stored state of its row rather
    /// than for its arguments (`Reason::is_apply_time`). A host reports it
    /// through the write's handle, as an apply-time rejection, not from the
    /// call.
    pub fn is_apply_time_rejection(&self) -> bool {
        self.reason.is_some_and(Reason::is_apply_time)
    }
}

impl Error {
    /// Whether a read needs large-value chunks this replica has requested
    /// from upstream but not received yet.
    pub fn is_missing_chunks(&self) -> bool {
        crate::large::is_missing(self)
    }
}

/// A write over a row this replica does not hold: a missing observation,
/// not a read-policy decision.
fn update_target_not_loaded(operation: &str, table: &str, row: RowUuid) -> Error {
    Error::new(
        ErrorCode::NotObserved,
        format!(
            "{operation} on table {table} needs the current row, but row {} is not loaded \
             locally; read or subscribe to the row before you {} it",
            row.0,
            operation.to_lowercase()
        ),
    )
}

/// A relation facade query (hopTo, gather, match), as clients send it: the
/// ordinary query it stands for, the way Jazz's validation normalizes it.
/// A union stays a relation query ([`union_plan`] reads its arms when it
/// compiles). Projections that rename or narrow the output are not
/// supported yet. `None` when the query is not a relation query.
fn normalize_relation(query: &Query, schema: &Schema) -> Result<Option<Query>, Error> {
    use crate::query::{RelationProjectExpr, RelationRowIdRef};
    let Some(relation) = &query.relation else {
        return Ok(None);
    };
    let not_yet = |what: &str| crate::values::unsupported(what.to_owned());
    let has_ordinary_clauses = !query.filters.is_empty()
        || !query.joins.is_empty()
        || query.flat_join.is_some()
        || !query.policy_branches.is_empty()
        || !query.reachable.is_empty()
        || !query.inherits.is_empty()
        || !query.includes.is_empty()
        || !query.order_by.is_empty()
        || query.aggregate.is_some()
        || query.limit.is_some()
        || query.offset != 0;
    if has_ordinary_clauses {
        return Err(crate::values::query_error(
            "relation query cannot be combined with ordinary query clauses",
        ));
    }
    if union_plan(query, schema)?.is_some() {
        if query.select.is_some() || !query.array_subqueries.is_empty() {
            return Err(not_yet("selections or relations on union queries"));
        }
        return Ok(Some(query.clone()));
    }
    let relation_error = |e: crate::query::QueryError| crate::values::query_error(e.to_string());
    let mut resolved = crate::query::relation_query_to_query(relation).map_err(relation_error)?;
    if resolved.table != query.table {
        return Err(crate::values::query_error(
            "relation query output table does not match its Query envelope",
        ));
    }
    if let Some(columns) =
        crate::query::relation_output_projection_if_present(relation).map_err(relation_error)?
    {
        let (scope, _) =
            crate::query::relation_output_projection(relation).map_err(relation_error)?;
        let table = schema.table(&resolved.table)?;
        let mut projected = BTreeSet::new();
        let identity = columns.iter().all(|column| {
            let same = match &column.expr {
                RelationProjectExpr::RowId(RelationRowIdRef::Current) => column.alias == "id",
                RelationProjectExpr::Column(reference) => {
                    reference.scope.as_deref() == Some(scope.as_str())
                        && reference.column == column.alias
                }
                RelationProjectExpr::RowId(_) => false,
            };
            if same && column.alias != "id" {
                projected.insert(column.alias.as_str());
            }
            same
        });
        let full = identity
            && projected.len() == table.columns.len()
            && table
                .columns
                .iter()
                .all(|column| projected.contains(column.name.as_str()));
        if !full {
            return Err(not_yet(
                "relation projections that rename or narrow the output columns",
            ));
        }
    }
    resolved.array_subqueries = query.array_subqueries.clone();
    resolved.select = query.select.clone();
    resolved.partial = query.partial.clone();
    resolved.relation = None;
    Ok(Some(resolved))
}

/// A public `UNION ALL`: each arm, by label, as the ordinary query it
/// stands for, and the order and window over the whole union. Every arm
/// reads the output table under its own read policy, so an arm never
/// widens access; a row matched by several arms is one result row per
/// arm.
pub(crate) struct UnionPlan {
    pub arms: Vec<(String, Query)>,
    pub order_by: Vec<crate::query::OrderBy>,
    pub offset: usize,
    pub limit: Option<usize>,
}

/// The union a relation query stands for, or `None` when it is not one.
pub(crate) fn union_plan(query: &Query, schema: &Schema) -> Result<Option<UnionPlan>, Error> {
    let Some(parts) = query
        .relation
        .as_ref()
        .and_then(|relation| crate::query::relation_union_parts(&relation.rel))
    else {
        return Ok(None);
    };
    let invalid = |message: &str| crate::values::query_error(message.to_owned());
    if parts.inputs.is_empty() {
        return Err(invalid("union requires at least one input"));
    }
    let mut labels = BTreeSet::new();
    let mut arms = Vec::with_capacity(parts.inputs.len());
    for arm in parts.inputs {
        if arm.label.is_empty()
            || arm.label.len() > 4096
            || arm.label.contains('\0')
            || !labels.insert(arm.label.clone())
        {
            return Err(invalid(
                "union arm labels must be 1..=4096 bytes, NUL-free, and unique",
            ));
        }
        if crate::query::relation_union_parts(&arm.input).is_some() {
            return Err(crate::values::unsupported("unions nested in union arms"));
        }
        let mut envelope = Query::from(query.table.as_str());
        envelope.relation = Some(crate::query::RelationQuery { rel: arm.input });
        let resolved = normalize_relation(&envelope, schema)?.expect("a relation query");
        arms.push((arm.label, resolved));
    }
    let mut order_by = Vec::new();
    for term in parts.order_by.unwrap_or_default() {
        if term
            .column
            .scope
            .as_deref()
            .is_some_and(|scope| scope != query.table)
        {
            return Err(invalid(
                "union order_by must be scoped to the union output table",
            ));
        }
        order_by.push(crate::query::OrderBy {
            column: term.column.column,
            direction: term.direction,
        });
    }
    Ok(Some(UnionPlan {
        arms,
        order_by,
        offset: parts.offset.unwrap_or(0),
        limit: parts.limit,
    }))
}

/// A union read with its window widened to start at its first row (limit
/// plus offset), as [`crate::db::sync::remote_query`] does for an ordinary
/// window: a replica holds the whole prefix and applies the offset itself.
/// `None` when `query` is not a union with an offset.
fn union_prefix(query: &Query) -> Option<Query> {
    use crate::query::RelationExpr;
    let parts = crate::query::relation_union_parts(&query.relation.as_ref()?.rel)?;
    let offset = parts.offset.filter(|offset| *offset > 0)?;
    let mut rel = RelationExpr::Union {
        inputs: parts.inputs,
    };
    if let Some(terms) = parts.order_by {
        rel = RelationExpr::OrderBy {
            input: Box::new(rel),
            terms,
        };
    }
    if let Some(limit) = parts.limit {
        rel = RelationExpr::Limit {
            input: Box::new(rel),
            limit: limit.saturating_add(offset),
        };
    }
    let mut prefix = query.clone();
    prefix.relation = Some(crate::query::RelationQuery { rel });
    Some(prefix)
}

/// Whether a read is a window: a limit or offset, of the query or of the
/// union it stands for.
fn is_windowed(query: &Query) -> bool {
    query.limit.is_some()
        || query.offset > 0
        || query
            .relation
            .as_ref()
            .and_then(|relation| crate::query::relation_union_parts(&relation.rel))
            .is_some_and(|parts| parts.limit.is_some() || parts.offset.is_some_and(|o| o > 0))
}

/// The text leading a policy rejection's message (its reason is
/// [`Reason::AuthorizationDenied`], its code `WriteRejected`).
pub const AUTHORIZATION_DENIED: &str = Reason::AuthorizationDenied.as_str();

/// How far ahead of the authority's clock a session's explicit write
/// timestamp may be (SPEC 3, INV-TX-7).
pub const SKEW_TOLERANCE_MS: i64 = 30_000;

/// How far past its own clock a store counts an HLC it received (see
/// [`Store::observe_hlc`]): the shard offset bound.
const HLC_SKEW_MS: u64 = shard::HLC_MAX_OFFSET_MS;

/// The text leading the message of a write the authority refuses for a
/// timestamp too far ahead (its reason is
/// [`Reason::ClientClockTooFarAhead`], its code `WriteRejected`).
pub const CLIENT_CLOCK_TOO_FAR_AHEAD: &str = Reason::ClientClockTooFarAhead.as_str();

/// A write a policy rejects.
///
/// The message reaches the writer (as a rejection's `detail`), so it stays
/// within what the writer may know: the table its write names, the
/// operation (INSERT, UPDATE, UPSERT, DELETE, RESTORE) and the check that
/// refused it (USING or WITH CHECK). Never a policy's clauses, which of
/// its branches failed, or anything read from rows the writer can't read.
/// A refused DELETE, and an update or upsert of a row the session may not
/// read, read alike whether or not the row exists. The table is named as
/// the schema the check ran through names it; on the sync path the
/// authority then renames stored names to its own current schema's
/// (`by_current_names`), so a writer on an older schema version may see
/// the table's newer name. That is still the table it wrote, and apps ship
/// every version and lens, so the name reveals nothing new.
fn denied(detail: impl std::fmt::Display) -> Error {
    rejected_for(
        Reason::AuthorizationDenied,
        format!("{AUTHORIZATION_DENIED}: {detail}"),
    )
}

/// A denial the commit's grounding found, which says so: each write passed
/// its check when it was staged.
fn refused_at_commit(mut error: Error) -> Error {
    if error.is_authorization_denied() {
        error
            .message
            .push_str(", on the state the whole transaction leaves behind");
    }
    error
}

/// A session's update or upsert of a row it may not read, or that does not
/// exist: the two read alike, so the answer reveals neither.
fn unreadable_target(verb: &str, table: &str) -> Error {
    denied(format_args!(
        "read policy denied {verb} on table {table}: the row does not exist or the session \
         may not read it"
    ))
}

/// A session's delete its DELETE policy refuses, or of a row that does not
/// exist: the two read alike, so the answer reveals neither.
fn delete_denied(table: &str) -> Error {
    denied(format_args!(
        "DELETE policy denied the target row in `{table}`, or it does not exist"
    ))
}

impl Error {
    /// Whether a policy rejected the write.
    pub fn is_authorization_denied(&self) -> bool {
        self.reason == Some(Reason::AuthorizationDenied)
    }
}

#[cfg(feature = "sqlite")]
impl Db {
    /// Every SQLite store holds complete history; this one is also the
    /// global authority (see [`Db::set_authority`]).
    #[cfg(feature = "sqlite")]
    pub async fn open_history_complete(config: DbConfig) -> Result<Self, Error> {
        let db = Self::open(config).await?;
        db.set_authority().await?;
        Ok(db)
    }

    /// Open an in-memory database on `config`.
    ///
    /// This is the low-level open that servers, relays and tests use, and it
    /// does not refuse an app whose schema holds Jazz's system tables (an
    /// encrypted app): a server stores and serves encrypted cells as they
    /// are. Only the client open paths refuse such a schema until the
    /// client's encryption hooks are installed
    /// ([`crate::binding_host::refuse_encrypted_app`]); the same holds for
    /// the other `open_*` constructors.
    #[cfg(feature = "sqlite")]
    pub async fn open(config: DbConfig) -> Result<Self, Error> {
        #[cfg(not(feature = "managed-storage-emulation"))]
        let conn = Storage::open_in_memory().map_err(storage)?;
        #[cfg(feature = "managed-storage-emulation")]
        let conn = Storage::managed_emulation_in_memory().map_err(storage)?;
        let chunk_reader = conn.shared_reader();
        Self::open_on(config, conn, chunk_reader, false, None).await
    }

    /// A durable store in one SQLite file (WAL unless `options.journal`
    /// says otherwise). Reopening restores rows, history, the commit seq
    /// and, for a replica, its pending uploads and history baselines; they are resent
    /// on the next connection.
    #[cfg(feature = "sqlite")]
    pub async fn open_at(
        config: DbConfig,
        path: &std::path::Path,
        options: FileOptions,
    ) -> Result<Self, Error> {
        Self::open_file(config, crate::host::StoreFile::open(path, options).await?).await
    }
}
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Open on `storage` (a host's SQL: [`Storage::from_connection`]), with
    /// no file: chunks live in the store itself.
    pub async fn open_storage(
        mut config: DbConfig,
        storage: Storage<Driver>,
    ) -> Result<Self, Error> {
        config.admit_history()?;
        let chunk_reader = storage.shared_reader();
        Self::open_on(config, storage, chunk_reader, false, None).await
    }

    /// Open on a file [`crate::host::StoreFile::open`] admitted, whose host
    /// tables may already have been read or written.
    pub async fn open_file(
        mut config: DbConfig,
        file: crate::host::StoreFile<Driver>,
    ) -> Result<Self, Error> {
        config.admit_history()?;
        let chunk_reader = file.chunk_reader()?;
        Self::open_on(
            config,
            file.conn,
            chunk_reader,
            file.open_reader.is_some(),
            file.authority_namespace,
        )
        .await
    }

    /// Initialize the real store and publish its first catalogue atomically.
    /// Failure leaves existing host and application tables unchanged; the
    /// returned database is usable only after the outer scope commits.
    pub async fn open_file_with_catalogue(
        config: DbConfig,
        file: crate::host::StoreFile<Driver>,
        change: crate::catalogue::CatalogueChange,
    ) -> Result<Self, Error> {
        Self::open_file_with_catalogue_checked(config, file, change, &[], async |_| Ok(())).await
    }

    /// Initialize and publish the first catalogue together with its host-table
    /// values, checking the admitted catalogue before committing.
    pub async fn open_file_with_catalogue_checked(
        mut config: DbConfig,
        file: crate::host::StoreFile<Driver>,
        change: crate::catalogue::CatalogueChange,
        kept: &[(crate::host::HostTable, Vec<u8>, Vec<u8>)],
        check: impl AsyncFnOnce(&Db<Driver>) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        config.admit_history()?;
        let chunk_reader = file.chunk_reader()?;
        let reopenable = file.open_reader.is_some();
        let conn = Rc::new(file.conn);
        conn.db_scope("jazz_initialize", async || {
            crate::format::admit(&conn).await?;
            let db = Self::open_initialized(config, conn.clone(), chunk_reader, reopenable).await?;
            db.provision_namespace(file.authority_namespace).await?;
            db.apply_catalogue_checked(change, kept, check).await?;
            Ok(db)
        })
        .await
    }

    /// Run `f` on the store's connection, outside any transaction handle's
    /// overlay (see [`crate::host`]).
    pub(crate) async fn with_host_connection<T>(
        &self,
        f: impl AsyncFnOnce(&crate::storage::Storage<Driver>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let _operation = self.write_operation().await;
        let conn = self.inner.without_overlay().conn.clone();
        f(&conn).await
    }

    async fn provision_namespace(&self, namespace: Option<uuid::Uuid>) -> Result<(), Error> {
        if let Some(namespace) = namespace {
            let inner = self.inner.without_overlay();
            // Before set_authority, namespace() only reads and cannot mint.
            match inner.namespace().await? {
                Some(stored) if stored != *namespace.as_bytes() => {
                    return Err(Error::new(
                        ErrorCode::AuthorityChanged,
                        "configured authority namespace differs from the stored namespace",
                    ));
                }
                Some(_) => {}
                None => inner.persist_namespace(*namespace.as_bytes()).await?,
            }
        }
        Ok(())
    }

    async fn open_on(
        config: DbConfig,
        conn: crate::storage::Storage<Driver>,
        chunk_reader: Option<Storage<Driver>>,
        reopenable: bool,
        namespace: Option<uuid::Uuid>,
    ) -> Result<Self, Error> {
        let conn = Rc::new(conn);
        conn.db_scope("jazz_initialize", async || {
            crate::format::admit(&conn).await?;
            let db = Self::open_initialized(config, conn.clone(), chunk_reader, reopenable).await?;
            db.provision_namespace(namespace).await?;
            Ok(db)
        })
        .await
    }

    async fn open_initialized(
        mut config: DbConfig,
        conn: Rc<crate::storage::Storage<Driver>>,
        chunk_reader: Option<Storage<Driver>>,
        reopenable: bool,
    ) -> Result<Self, Error> {
        #[cfg(feature = "e2ee-client")]
        if let Some(hooks) = &config.e2ee {
            crate::e2ee::refuse_stored_defaults(&config.schema, hooks.declarations())?;
        }
        // Before the first statement is prepared: the flag is read at
        // prepare time.
        conn.configure_for_db()?;
        // A schema this store has not admitted is reached along the lenses
        // the app ships: from a version it admitted, else from the first
        // version, each admitted as the authority admits it.
        let names = crate::names::Names::load(&conn).await?;
        let admitted = |version: &crate::ids::SchemaVersionId| names.get(version).is_some();
        if names.stored_tables().is_empty() {
            #[cfg(all(feature = "sqlite", any(test, feature = "testing")))]
            if config.current.is_none()
                && !config.migrations.schemas.is_empty()
                && config.may_open_alone
                && std::env::var_os("JAZZ_CURRENT_ONLY").is_some()
                && !IN_SCRATCH.with(Cell::get)
            {
                config.current = current_version(&config.schema, &config.migrations)
                    .await
                    .ok();
            }
            if config
                .current
                .as_ref()
                .is_some_and(|current| current.fits(&config.schema))
            {
                return Self::open_named(config, conn, chunk_reader, reopenable, false).await;
            }
        }
        config.current = None;
        if names.get(&config.schema.version_id()).is_none() {
            config.lower_migrations()?;
        }
        let steps = migration_path(&config.migrations, &config.schema, admitted);
        let Some((first, _)) = steps.first() else {
            if let Some(error) = outside_migrations(&config.migrations, &config.schema, admitted) {
                return Err(error);
            }
            return Self::open_named(config, conn, chunk_reader, reopenable, false).await;
        };
        // A store without tables yet creates them once, after the last
        // version is admitted, rather than altering them version by version.
        let defer = names.stored_tables().is_empty();
        let target = std::mem::replace(&mut config.schema, first.clone());
        let db = Self::open_named(config, conn, chunk_reader, reopenable, defer).await?;
        // Installing the schema: admitted along the lenses, checked against
        // the one the store opened under, and its declaration order made
        // tag order, all or nothing.
        db.inner
            .without_overlay()
            .conn
            .begin_savepoint("jazz_install")?;
        let installed: Result<_, Error> = (async {
            let _ = db.admit_along_migrations(&target).await?;
            db.inner.without_overlay().create_deferred_tables().await?;
            {
                let inner = db.inner.without_overlay();
                let owner = Rc::new(inner.named(&target));
                for table in owner.tables.values() {
                    if let Some(current) = inner.owner().by_stored(&table.stored) {
                        check_branch_removal(current, table)?;
                    }
                }
                inner.align_tags(&owner).await?;
                Ok(owner)
            }
        })
        .await;
        db.inner
            .without_overlay()
            .conn
            .end_savepoint("jazz_install", installed.is_ok())?;
        let owner = installed?;
        {
            let inner = db.inner.without_overlay();
            inner.owner_version.set(target.version_id());
            inner.owner.replace(owner);
            inner.reset_everything().await;
            // Pending writes upload under the version they were written
            // in, and replay by the names of the one now current.
            inner.pending_revision_base.set(
                inner.pending_revision_base.get()
                    + inner.client().map_or(0, |client| client.pending_revision())
                    + 1,
            );
            inner.client.replace(None);
            inner.load_client().await?;
            inner.load_purged().await?;
            db.inner
                .pending
                .replace(inner.client().map(|client| client.pending.clone()));
            db.inner.publish_schema();
        }
        Ok(db)
    }

    /// Admit `schema` along the app's lenses when this store lacks it and
    /// they lead to it from a version it admitted or from the first one
    /// (SPEC 10.7); whether they did.
    async fn admit_along_migrations(&self, schema: &JazzSchema) -> Result<bool, Error> {
        self.lower_migrations()?;
        if schema.version_id() != self.inner.without_overlay().owner_version.get() {
            self.admit_skipped().await?;
        }
        let steps = {
            let inner = self.inner.without_overlay();
            migration_path(&self.inner.migrations.borrow(), schema, |version| {
                inner.names().get(version).is_some()
            })
        };
        let along = !steps.is_empty();
        if !along {
            let inner = self.inner.without_overlay();
            if let Some(error) =
                outside_migrations(&self.inner.migrations.borrow(), schema, |version| {
                    inner.names().get(version).is_some()
                })
            {
                return Err(error);
            }
        }
        for (schema, lenses) in steps {
            if self.inner.names().get(&schema.version_id()).is_none() {
                self.admit(schema, &lenses).await?;
            }
        }
        Ok(along)
    }

    /// Tests: how many versions this store skipped.
    #[cfg(any(test, feature = "testing"))]
    pub fn skipped_versions_for_test(&self) -> usize {
        self.inner.names().skipped_versions().count()
    }

    /// Admit the versions this store skipped when it opened under the
    /// current one alone (see [`crate::current`]): something needs one of
    /// them (a client of an earlier build, another schema to admit). Their
    /// columns are stored already, so no row changes.
    #[cfg(feature = "sqlite")]
    pub(crate) async fn admit_skipped(&self) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        if inner.names().skipped_versions().next().is_none() {
            return Ok(());
        }
        self.lower_migrations()?;
        let current = inner.owner().jazz.clone();
        let migrations = self.inner.migrations.borrow().clone();
        let versions = history(&current, &migrations).await?;
        let mut schemas = Vec::new();
        for (version, jazz, names) in versions {
            match inner.names().skipped(&version) {
                Some(digest) if digest == crate::names::names_digest(&names) => {}
                None if version == current.version_id() => continue,
                _ => {
                    return Err(schema_error(
                        "the app's migrations are not the ones its current version was \
                         generated from: run `npx jazz-tools generate`",
                    ));
                }
            }
            schemas.push(Schema::stored_as(&jazz, &names, inner.names().tags()));
        }
        let conn = inner.conn.clone();
        let mut names = inner.names();
        let mut physical = inner.physical();
        conn.db_scope("jazz_skipped", async || {
            for schema in &schemas {
                names.mint(&conn, schema).await?;
                let ddl = Rc::make_mut(&mut physical).union(schema)?;
                execute_script(&conn, &ddl).await?;
            }
            Rc::make_mut(&mut names)
                .admit_skipped(&conn, &schemas)
                .await
        })
        .await?;
        inner.names.replace(names);
        inner.physical.replace(physical);
        {
            let mut admitted = inner.admitted.borrow_mut();
            let admitted = Rc::make_mut(&mut *admitted);
            admitted.splice(0..0, schemas.into_iter().map(|s| (s.version, s.jazz)));
        }
        inner.admitted_types.take();
        inner.retention_by_version.borrow_mut().clear();
        inner.reset_everything().await;
        Ok(())
    }

    /// Only a store [`Db::open`] opens in memory skips versions.
    #[cfg(not(feature = "sqlite"))]
    pub(crate) async fn admit_skipped(&self) -> Result<(), Error> {
        Ok(())
    }

    /// `defer`: a store without tables keeps their DDL (see
    /// [`crate::values::DeferredDdl`]) for [`Store::create_deferred_tables`]
    /// to run once the versions after this one are admitted.
    async fn open_named(
        mut config: DbConfig,
        conn: Rc<crate::storage::Storage<Driver>>,
        chunk_reader: Option<Storage<Driver>>,
        reopenable: bool,
        defer: bool,
    ) -> Result<Self, Error> {
        // A version this file admitted keeps its names; another one is
        // named against the most recently admitted.
        let mut names = crate::names::Names::load(&conn).await?;
        // The newest version (one new to this file, or the one it admitted
        // last) is current from now on; an older one (a server reopening
        // under its genesis schema, or an older client) leaves the tags as
        // they are.
        let version = config.schema.version_id();
        let newest = names.get(&version).is_none() || names.latest_version() == Some(version);
        // Every version an earlier process admitted is admitted again, with
        // the names it was stored under.
        let mut admitted = crate::catalogue::admitted(&conn).await?;
        let current = config.current.take();
        // First, as in `mirror_versions_steps`: the current version may
        // require a column an earlier one stored as optional.
        if let Some(current) = &current {
            let nulls = current.null_defaults()?;
            names.add_null_defaults(&nulls)?;
            crate::null_defaults::NullDefaults::record(&conn, &nulls).await?;
            names.publish_null_defaults();
        }
        let schema = match &current {
            Some(current) => {
                Schema::stored_as(&config.schema, &current.stored_names(), names.tags())
            }
            None => names.resolve(&config.schema, &[], names.latest())?,
        };
        names.check_branches(&schema)?;
        names.check_types(&schema)?;
        // A version new to this file without lenses is named against the
        // latest admitted one. It may lack a branch column (an older client
        // reads it at its default), but may not give one another type: that
        // would be a new stored column, and the rows are keyed by the old.
        if names.get(&version).is_none()
            && let Some((_, latest)) = names
                .latest_version()
                .and_then(|latest| admitted.iter().find(|(id, _)| *id == latest))
        {
            let before = names.resolve(latest, &[], names.latest())?;
            for table in schema.tables.values() {
                if let Some(current) = before.by_stored(&table.stored) {
                    check_branch_retype(current, table)?;
                }
            }
        }
        // Variants are tagged before any DDL: an enum default is its tag.
        names.mint(&conn, &schema).await?;
        // The stored tables the current version declares, and what only
        // earlier ones do.
        let alone = match &current {
            Some(current) => {
                let (created, mut added) = current.tables(&schema);
                added.attach_tags(names.tags());
                names.mint(&conn, &added).await?;
                Some((created, added))
            }
            None => None,
        };
        let chunks = crate::large::Chunks::new(
            chunk_reader.map(|c| {
                Arc::new(futures::lock::Mutex::new(c)) as Arc<dyn crate::large::ChunkReader>
            }),
            config.chunk_store.clone(),
            config.host_chunk_io,
        );
        conn.execute_batch(crate::large::DDL)
            .await
            .map_err(storage)?;
        crate::large::open_offload(&conn, &chunks).await?;
        // Nodes a transaction writes stay cached until it ends: until then
        // the reader connection cannot see them.
        let committed = chunks.clone();
        conn.commit_hook(Some(move || {
            committed.unpin();
            false
        }))
        .map_err(storage)?;
        let rolled_back = chunks.clone();
        // SQLite's own rollbacks (after a full disk, say) count too.
        let rollback_key = crate::values::rollback_key(&conn);
        conn.rollback_hook(Some(move || {
            rolled_back.unpin();
            crate::values::note_rollback(rollback_key);
        }))
        .map_err(storage)?;
        let owned_tables = names.stored_tables();
        let fresh = owned_tables.is_empty();
        // A reopened store keeps every column earlier schemas added; bring
        // it up to this schema without touching what is already there.
        let mut deferred = None;
        let mut triggers = None;
        let physical = if fresh {
            let mut physical = Schema {
                tables: BTreeMap::new(),
                jazz: config.schema.clone(),
                version: config.schema.version_id(),
                policies_from: None,
                bundle: None,
                stored_names: false,
            };
            if let Some((created, added)) = &alone {
                let mut ddl = crate::values::DeferredDdl::default();
                physical.union_deferred(created, &mut ddl)?;
                physical.union_deferred(added, &mut ddl)?;
                // Over columns of both, so made once all exist.
                for index in schema.tables.values().flat_map(Table::null_read_indexes) {
                    ddl.after(&index);
                }
                execute_script(&conn, &ddl.script()).await?;
            } else if defer {
                let mut ddl = crate::values::DeferredDdl::default();
                physical.union_deferred(&schema, &mut ddl)?;
                #[cfg(any(test, feature = "testing"))]
                crate::values::note_deferred_tables(conn.key(), Some(&ddl));
                deferred = Some(ddl);
            } else {
                execute_script(&conn, &schema.ddl()).await?;
                physical.union(&schema)?;
            }
            physical
        } else {
            // SQLite knows a stored column by name only. Every version the
            // file admitted gives the columns it stores their types, in
            // admission order and then the opening schema, as the live
            // store's union grew: the opening schema is not always the
            // newest (a server core reopens under its genesis while later
            // versions' tables and columns take writes, #4769).
            // The store's triggers, read once (`sqlite_master` has no
            // index): their large-value column lists here, and below the
            // commit seq's, which only `commit_seq::recover` creates.
            let read = crate::schema_objects::triggers(&conn).await?;
            let mut physical = stored_schema(&conn, &config.schema, &owned_tables, &read).await?;
            triggers = Some(read);
            let mut ddl = String::new();
            for (version, earlier) in &admitted {
                if *version == config.schema.version_id() {
                    continue;
                }
                if let Some(stored) = names.get(version) {
                    ddl.push_str(&physical.union(&Schema::stored_as(
                        earlier,
                        stored,
                        names.tags(),
                    ))?);
                }
            }
            ddl.push_str(&physical.union(&schema)?);
            execute_script(&conn, &ddl).await?;
            physical
        };
        match (&current, &alone) {
            (Some(current), Some((_, added))) => {
                names.admit_current(&conn, &schema, added, current).await?;
            }
            _ => names.admit(&conn, &schema).await?,
        }
        conn.execute_batch(sync::PENDING_DDL)
            .await
            .map_err(storage)?;
        conn.execute_batch(sync::SYNC_DDL).await.map_err(storage)?;
        // beta.8 recorded truncated rows in `_jazz_row_history`; nothing
        // reads it since truncations write a version of their own.
        // A read worker opens after the writer, which dropped it already.
        if !conn.is_read_only() {
            conn.execute_batch("DROP TABLE IF EXISTS _jazz_row_history")
                .await
                .map_err(storage)?;
        }
        let (withheld, withheld_positioned) = sync::open_withheld(&conn).await?;
        // The commit seq resumes after the newest version the store
        // numbered as the authority (a replica's own counter resumes in
        // `load_client`), read from its `_jazz_meta` row: only tables the
        // row does not cover yet are scanned (`commit_seq`, jazz#6367).
        // Tables not created yet hold no rows: there is nothing to scan.
        let recovered = crate::commit_seq::recover(
            &conn,
            physical.tables.keys().filter(|_| deferred.is_none()),
            crate::commit_seq::Cover::Read,
            triggers.as_deref(),
        )
        .await?;
        let seq = recovered.seq;
        let seq_uncovered = !recovered.scanned.is_empty();
        let version = config.schema.version_id();
        admitted.retain(|(id, _)| *id != version);
        admitted.push((version, config.schema.clone()));
        let owner = Rc::new(schema.clone());
        let fan = fanout::Fanout::default();
        let coalesced = fan.coalesced.clone();
        let fanout_stats = fan.stats.clone();
        let backlog_limit = fan.backlog_limit.clone();
        let db = Self {
            view: None,
            defer_fetches: false,
            origin: None,
            inner: Rc::new(Store {
                sessions: RefCell::default(),

                #[cfg(any(test, feature = "testing"))]
                composite_scans: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                mask_queries: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                parameter_cap: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                newer_version_checks: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                opening_mask_deferrals: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                seq_scans: RefCell::new(recovered.scanned),
                #[cfg(any(test, feature = "testing"))]
                abort_in_seq_cover: Cell::default(),
                #[cfg(any(test, feature = "testing"))]
                fail_after_withhold: Cell::default(),
                seq_uncovered: Cell::new(seq_uncovered),
                creator_missing: RefCell::default(),
                creator_armed: Cell::new(false),
                creator_stale: Cell::new(true),
                creator_failures: Cell::new(0),
                creator_retry_at: Cell::new(None),
                accepted: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                overlay_replays: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                own_settle_wakes: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                failing_pulls: Default::default(),
                #[cfg(all(feature = "e2ee-client", any(test, feature = "testing")))]
                pausing_advice_seal: Default::default(),
                #[cfg(any(test, feature = "testing"))]
                failing_ticks: Default::default(),
                replayed_commits: Cell::default(),
                echo_probes: Cell::default(),
                encryption_stage: RefCell::default(),
                encryption_stage_version: Cell::default(),
                next_advice: Cell::new(sync::fresh_advice_base()),
                upstream: RefCell::default(),
                transports: RefCell::default(),
                session_controls: RefCell::default(),
                migrations: RefCell::new(config.migrations),
                later: RefCell::new(config.later),
                backlog_limit,
                fanout_stats,
                coalesced,
                pending_revision_base: Cell::default(),
                pending: RefCell::default(),
                refusals: RefCell::default(),
                batches: RefCell::default(),
                prior_seq: Cell::new(0),
                prior_served: Cell::default(),
                purged: RefCell::default(),
                purge_horizon_ms: config.purge_horizon_ms,
                purge_failures: Cell::default(),
                purge_retry_at: Cell::default(),
                #[cfg(any(test, feature = "testing"))]
                failing_purges: Cell::default(),
                prior_hold: Cell::default(),
                prior_ack_point: Cell::default(),
                released_reads: RefCell::default(),
                published_schema: RefCell::new(owner.clone()),
                write_layouts: RefCell::default(),
                published_versions: RefCell::default(),
                validated_shapes: RefCell::default(),
                upload_cleanup: Rc::default(),
                reclaimed_at: Cell::default(),
                ingress: Cell::default(),
                #[cfg(any(test, feature = "testing"))]
                reclaim_passes: Cell::default(),
                #[cfg(any(test, feature = "testing"))]
                governed_builds: Cell::default(),
                operation: futures::lock::Mutex::new(()),
                staging_policy: Cell::default(),
                base_wait: Cell::new(sync::BASE_WAIT),
                unit_inserts: RefCell::default(),
                account_registry: RefCell::default(),
                #[cfg(feature = "e2ee-client")]
                e2ee: config.e2ee,
                add_creator_as_member: config.add_creator_as_member,
                e2ee_salt: {
                    let mut salt = [0; 32];
                    if cfg!(feature = "e2ee-client") {
                        salt[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
                        salt[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
                    }
                    salt
                },

                client: RefCell::new(None),
                fan: RefCell::new(fan),
                composite_tables: Default::default(),
                names: RefCell::new(Rc::new(names)),
                admitted: RefCell::new(Rc::new(admitted)),
                owner_version: Cell::new(owner.jazz.version_id()),
                owner: RefCell::new(owner),
                physical: RefCell::new(Rc::new(physical)),
                deferred_ddl: RefCell::new(deferred),
                admitted_types: RefCell::default(),
                opened_ms: (config.clock.as_ref())
                    .map_or_else(shard::wall_clock_ms, |clock| clock()),
                clock: config
                    .clock
                    .unwrap_or_else(|| Box::new(shard::wall_clock_ms)),
                resumes_after: Cell::default(),
                shard: RefCell::default(),
                claims: RefCell::new(HashMap::new()),
                pending_nodes: RefCell::new(Vec::new()),
                derived: RefCell::new(Vec::new()),
                since_tick: RefCell::new(Vec::new()),
                merge_bases: RefCell::new(HashMap::new()),
                inherited_merge_bases: RefCell::new(HashMap::new()),
                #[cfg(any(test, feature = "testing"))]
                decision_reads: Cell::new(0),
                #[cfg(feature = "testing")]
                blind_link_fast_paths: Cell::new(0),
                decisions: RefCell::default(),
                #[cfg(feature = "testing")]
                decision_log: RefCell::default(),
                #[cfg(feature = "testing")]
                decision_log_pending: RefCell::default(),
                origins: RefCell::default(),
                merge_fetches: RefCell::default(),
                merge_answers: Cell::new(0),
                removals: RefCell::default(),
                removal_seq: Cell::new(0),
                removal_source: Cell::new(None),
                #[cfg(feature = "testing")]
                unnameable_merge_images: Cell::new(false),
                #[cfg(any(test, feature = "testing"))]
                views_awaiting_for_test: Cell::new(false),
                origins_uncached: Cell::new(false),
                copies: RefCell::default(),
                authored_in_upload: RefCell::default(),
                deciding: Cell::new(false),
                serializable_unit: Cell::new(false),
                #[cfg(any(test, feature = "testing"))]
                origin_lookups: Cell::new(0),
                core_merge_write: Cell::new(false),
                unit_shape: Cell::new((0, false)),
                possession: RefCell::new(None),
                own_order: RefCell::new(HashMap::new()),
                bundles: RefCell::new(HashMap::new()),
                views: RefCell::new(BTreeMap::new()),
                settled_bundles: RefCell::new(HashMap::new()),
                overlay: RefCell::new(None),
                seq: Cell::new(0),
                merging: Cell::new(false),
                me: Cell::new(0),
                last_stamp: Cell::new((0, 0)),
                totals_from: Cell::default(),
                hlc_last: Cell::new(0),
                as_sent: RefCell::new(BTreeMap::new()),
                stored_view: RefCell::new(None),
                retention: RefCell::default(),
                retention_by_version: RefCell::default(),
                bundle_views: RefCell::default(),
                governed_views: RefCell::default(),
                version_stored_views: RefCell::default(),
                store_retry: RefCell::default(),
                authors: RefCell::new(AuthorCodes::default()),
                image_inserts: RefCell::default(),
                current_batch: RefCell::default(),
                check_plans: RefCell::new(CheckPlans::default()),
                changed: RefCell::new(Vec::new()),
                deferred: RefCell::new(None),
                trusted_rows: RefCell::new(BTreeMap::new()),
                inherited_heads: RefCell::new(HashMap::new()),
                unit_deletes: RefCell::new(Vec::new()),
                column_codes: RefCell::default(),
                gone: RefCell::new(Vec::new()),
                #[cfg(any(test, feature = "testing"))]
                evidence_copies: std::cell::Cell::new(0),
                #[cfg(any(test, feature = "testing"))]
                inserted_copies: std::cell::Cell::new(0),
                authority: Default::default(),
                chunks,
                clock_for_test: Default::default(),
                closed: Default::default(),
                conn,
                follow_memo: Rc::default(),
                facts: RefCell::default(),
                wakes: Rc::default(),
                held_acks: Default::default(),
                ids: RefCell::new(
                    config
                        .id_source
                        .unwrap_or_else(|| Box::new(crate::options::ProductionRowIdSource)),
                ),
                kept_variants: Default::default(),
                merge_budget: Cell::new(jazz_text::MERGE_WORK_BUDGET),
                merge_tokens: RefCell::new(jazz_text::TokenCache::new()),
                merge_fallbacks: Default::default(),
                mutation_admission_closed: Default::default(),
                non_durable: Default::default(),
                pins_required: Default::default(),
                pruned_txs: std::cell::Cell::new(None),
                reopenable,
                seed_floor: Default::default(),
                slow: Default::default(),
                system_node: config.system_node.unwrap_or(config.identity.node),
                identity: config.identity,
                unsupported_versions: Default::default(),
                upstream_rejections: Default::default(),
                withheld: RefCell::new(Rc::new(withheld)),
                withheld_positioned: Cell::new(withheld_positioned),
            }),
        };
        db.inner.publish_schema();
        {
            let inner = db.inner.without_overlay();
            // The newest schema is current: its declaration order is tag
            // order.
            if newest {
                let owner = inner.owner();
                let conn = inner.conn.clone();
                conn.db_scope("jazz_align", async || inner.align_tags(&owner).await)
                    .await?;
            }
            inner.seq.set(seq);
            inner.load_client().await?;
            db.inner
                .pending
                .replace(inner.client().map(|client| client.pending.clone()));
            inner.load_shard().await?;
            inner.load_purged().await?;
            // Validate persisted namespace metadata when opening the store.
            inner.stored_namespace().await?;
            // An open does no creator index work, not even reading the
            // catalogue for it: ticks after an existing store's first write
            // find and build what is missing; a fresh store is being
            // created, so its ticks may do that now.
            if fresh {
                inner.creator_armed.set(true);
            }
        }
        Ok(db)
    }

    /// The newest commit seq this database has handed out; its transaction
    /// ids are `(seq, node)`. A host that later gives the same node to a
    /// fresh (in-memory) database seeds it with this through
    /// [`Db::seed_seq_floor`], so no transaction id is reused: the
    /// authority deduplicates uploads by id and would drop the new write.
    pub fn seq_high_water(&self) -> u64 {
        let seq = match self.inner.operation.try_lock() {
            Some(_lease) => self.inner.seq.get(),
            None => self.inner.prior_seq.get(),
        };
        seq.max(self.inner.seed_floor.get())
    }

    /// Never hand out a commit seq at or below `floor`.
    pub fn seed_seq_floor(&self, floor: u64) {
        self.inner
            .seed_floor
            .set(self.inner.seed_floor.get().max(floor));
        if let Some(_lease) = self.inner.operation.try_lock() {
            self.inner.seq.set(self.inner.seq.get().max(floor));
        }
    }

    /// Report pending revisions above `floor` from now on: a host that
    /// replaces a store with a fresh one continues the old one's revision,
    /// so a status read across the swap never looks unchanged.
    pub fn seed_pending_revision(&self, floor: u64) {
        let current = self.inner.pending_revision();
        if current <= floor {
            self.inner
                .pending_revision_base
                .set(self.inner.pending_revision_base.get() + floor + 1 - current);
        }
    }

    /// Keep the uploads the authority refuses, for a host that tells its
    /// caller of the ones no wait claimed.
    /// Refused commits of this store's own are kept in its retry store
    /// until [`Db::discard_rejected_transaction`]; a reopened store that
    /// still holds some tracks again and reports them anew.
    pub fn track_upstream_rejections(&self) {
        self.inner
            .upstream_rejections
            .borrow_mut()
            .get_or_insert_with(Vec::new);
    }

    /// Report again, through [`Db::take_upstream_rejections`], each refused
    /// commit the retry store still holds and that is not already waiting
    /// to be taken: for a host that could not deliver it before (no
    /// listener yet). Does nothing unless refusals are tracked.
    pub async fn requeue_rejected_transactions(&self) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        if inner.upstream_rejections.borrow().is_none() {
            return Ok(());
        }
        let writer = *inner.identity.node.as_bytes();
        let retained = inner.rejected_transactions().await?;
        let mut rejections = inner.upstream_rejections.borrow_mut();
        let queued = rejections.as_mut().expect("tracked");
        for rejected in retained {
            if !queued
                .iter()
                .any(|r| r.writer == writer && r.seq == rejected.seq)
            {
                let rows = inner.rejected_rows(
                    rejected
                        .ops
                        .iter()
                        .map(|op| (op.write.table(), RowUuid::from_bytes(op.write.row()))),
                );
                queued.push(UpstreamRejection {
                    writer,
                    seq: rejected.seq,
                    error: rejected.error,
                    serializable: rejected.serializable,
                    rows,
                });
            }
        }
        Ok(())
    }

    /// The catalogue versions an upstream sent that this build cannot read
    /// (a column type or other variant it does not know): each skipped, with a
    /// `SchemaVersionUnsupported` error saying why. The store keeps syncing
    /// the versions it knows.
    pub fn unsupported_schema_versions(&self) -> Vec<(crate::ids::SchemaVersionId, Error)> {
        self.inner
            .unsupported_versions
            .borrow()
            .iter()
            .map(|(id, why)| {
                let mut error = Error::new(
                    ErrorCode::Schema,
                    format!(
                        "schema version {} is not supported by this version of Jazz ({why}); \
                         upgrade it to read that version",
                        id.0
                    ),
                );
                error.reason = Some(Reason::SchemaVersionUnsupported);
                (*id, error)
            })
            .collect()
    }

    /// This store's own commits the authority refused, with their payloads,
    /// oldest first (INV-TX-9). Kept only while
    /// [`Db::track_upstream_rejections`] is on, until discarded.
    pub async fn rejected_transactions(&self) -> Result<Vec<RejectedTransaction>, Error> {
        let _operation = self.write_operation().await;
        self.inner.without_overlay().rejected_transactions().await
    }

    /// Drop a refused commit's payload once its refusal was reported.
    pub async fn discard_rejected_transaction(&self, seq: u64) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.inner.without_overlay().discard_rejected(seq).await
    }

    /// The uploads the authority refused since the last call, by the node
    /// and seq of the commit (this store's, or the relayed session's that
    /// wrote it) (empty unless [`Db::track_upstream_rejections`] was called).
    pub fn take_upstream_rejections(&self) -> Vec<UpstreamRejection> {
        self.inner
            .upstream_rejections
            .borrow_mut()
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Serve as the global authority: subscriptions this store settles,
    /// its own and its subscribers', report `DurabilityTier::Global`. A
    /// store without the role (a relay with no upstream) settles at `Local`.
    ///
    /// A store with no upstream mints its authority namespace here, once,
    /// and keeps it in the file (INV-SYNC-54), so a copy of the store taken
    /// before any client connected (a backup) carries it: its replicas
    /// still follow it once it is restored. A store that cannot write it
    /// now mints it when it first serves its catalogue, as before.
    ///
    /// # Errors
    ///
    /// Returns a protocol error if the database was opened with encryption
    /// hooks (`DbConfig::with_e2ee`). Only clients seal and open encrypted
    /// cells, and an authority must store and serve them as they are.
    pub async fn set_authority(&self) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.admit_skipped().await?;
        let inner = self.inner.without_overlay();
        if inner.e2ee_hooks().is_some() {
            return Err(Error::new(
                ErrorCode::Protocol,
                "a database with encryption hooks cannot serve as the authority",
            ));
        }
        inner.authority.set(true);
        if inner.publishes_catalogue() {
            // A storage failure here surfaces again, with its error, from
            // the first catalogue it serves, which mints it then.
            let _ = inner.namespace().await;
        }
        Ok(())
    }

    /// Read account founders from `registry` in the checks beside the
    /// account tables' policies (E2EE protocol R5, R6). Without one, a
    /// store has no account links, so a session's own login tells how its
    /// account was founded.
    pub fn set_account_registry(&self, registry: Rc<dyn AccountRegistryView<Driver>>) {
        self.inner.account_registry.replace(Some(registry));
    }

    /// Refuse every session but SYSTEM's that is not pinned to a published
    /// bundle: a core serves its app only through createJazz, which pins
    /// each session it opens, so no session is governed by this store's
    /// own permissions.
    pub fn require_session_pins(&self) {
        self.inner.pins_required.set(true);
    }

    /// Run `write`, one standalone write, under a thin client's own id for
    /// it, `key` (its node and that node's counter, SPEC 8 §8.14). The
    /// commit's writer is [`sync::origin_node`] of `author` (the session the
    /// write runs as) and the client's node, at the client's counter: the
    /// same on every server, and no other identity's. The authority records
    /// the commit's fate under it; a replica uploads it under it. A resend
    /// of the same key by the same author, here or through another server of
    /// the same authority, is not written again: it returns what this store
    /// knows of the first. A write that fails, or makes no commit, leaves
    /// nothing under the id. Issue the write through the handle supplied to the callback.
    pub async fn write_as_origin(
        &self,
        key: crate::tx::TxId,
        author: &AuthorSubject,
        write: impl AsyncFnOnce(&Db<Driver>) -> Result<WriteHandle, Error>,
    ) -> Result<OriginWrite, Error> {
        let _operation = self.inner.acquire_operation().await;
        let (node, tx) = (sync::origin_node(author, *key.node.as_bytes()), key.time.0);
        {
            let inner = self.inner.without_overlay();
            match inner.origin_fate(node, tx, author).await? {
                OriginFate::Unseen => {}
                OriginFate::Pending | OriginFate::Accepted => return Ok(OriginWrite::Repeat),
                OriginFate::Rejected(error) => return Err(error),
            }
        }
        let scoped = Db {
            inner: self.inner.clone(),
            view: self.view.clone(),
            defer_fetches: self.defer_fetches,
            origin: Some(OriginWriteContext {
                key: Cell::new(Some((node, tx))),
                operation: futures::lock::Mutex::new(()),
            }),
        };
        write(&scoped).await.map(OriginWrite::Written)
    }

    /// Whether the lease [`Db::write_operation`] takes is held (by someone:
    /// a lease does not say whose).
    fn holds_write_operation(&self) -> bool {
        match &self.origin {
            Some(origin) => origin.operation.try_lock().is_none(),
            None => self.inner.operation.try_lock().is_none(),
        }
    }

    async fn write_operation(&self) -> futures::lock::MutexGuard<'_, ()> {
        if let Some(origin) = &self.origin {
            origin.operation.lock().await
        } else {
            self.inner.acquire_operation().await
        }
    }

    /// Whether this store is the global authority.
    pub fn is_authority(&self) -> bool {
        self.inner.authority.get()
    }

    /// The identity of table `table` of this handle's schema: the same
    /// UUID on the authority and every replica of it, for the table's whole
    /// life (a rename keeps it), and never another app's. `Ok(None)` when
    /// the schema has no such table.
    ///
    /// Identities are the authority's: a replica answers once it has
    /// mirrored the authority's catalogue with this schema version in it,
    /// and fails with code `NotObserved` until then (a version only this
    /// replica admitted has none yet).
    pub async fn table_identity(
        &self,
        table: &str,
    ) -> Result<Option<GlobalPhysicalTableId>, Error> {
        Ok(self
            .stored_identity(table, None)
            .await?
            .map(GlobalPhysicalTableId))
    }

    /// The logical names in this handle's schema, keyed by stable table identity.
    /// None until the authority's catalogue for this version has been observed.
    pub async fn table_names_by_identity(
        &self,
    ) -> Result<Option<BTreeMap<GlobalPhysicalTableId, String>>, Error> {
        let _operation = self.write_operation().await;
        let schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let Some(namespace) = inner.namespace().await? else {
            return Ok(None);
        };
        if !inner.names_confirmed(&schema.version) {
            return Ok(None);
        }
        Ok(Some(
            schema
                .tables
                .iter()
                .map(|(name, table)| {
                    (
                        GlobalPhysicalTableId(crate::names::identity(
                            namespace,
                            &table.stored,
                            None,
                        )),
                        name.clone(),
                    )
                })
                .collect(),
        ))
    }

    /// The identity of column `column` of table `table` of this handle's
    /// schema, as [`Db::table_identity`]. A column dropped and added again
    /// keeps its identity only with the type it had; with another one it is
    /// a new column.
    pub async fn column_identity(
        &self,
        table: &str,
        column: &str,
    ) -> Result<Option<GlobalPhysicalColumnId>, Error> {
        Ok(self
            .stored_identity(table, Some(column))
            .await?
            .map(GlobalPhysicalColumnId))
    }

    async fn stored_identity(
        &self,
        table: &str,
        column: Option<&str>,
    ) -> Result<Option<uuid::Uuid>, Error> {
        let _operation = self.write_operation().await;
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let schema = active_schema.clone();
        let version = schema.version;
        let namespace = inner.namespace().await?;
        let (Some(namespace), true) = (namespace, inner.names_confirmed(&version)) else {
            return Err(Error::new(
                ErrorCode::NotObserved,
                "this store has not received its authority's catalogue for this schema version yet",
            ));
        };
        let Some(table) = schema.tables.get(table) else {
            return Ok(None);
        };
        Ok(match column {
            None => Some(crate::names::identity(namespace, &table.stored, None)),
            Some(column) => table
                .columns
                .iter()
                .find(|c| c.name == column)
                .map(|c| crate::names::identity(namespace, &table.stored, Some(&c.stored))),
        })
    }

    /// Select this handle's vocabulary and current governing policy.
    fn operation_schema(&self) -> Rc<Schema> {
        self.execution_schema(&self.inner.published_schema.borrow())
    }

    /// Retained current-governed views keep their names, but not an old owner
    /// policy. Exact registered views and published bundle pins stay fixed.
    fn execution_schema(&self, owner: &Rc<Schema>) -> Rc<Schema> {
        let Some(view) = &self.view else {
            return owner.clone();
        };
        match &view.policies_from {
            Some(policies) if policies.bundle.is_none() => {
                if Rc::ptr_eq(policies, owner) {
                    view.clone()
                } else {
                    Rc::new((**view).clone().with_policies_of(owner.clone()))
                }
            }
            _ => view.clone(),
        }
    }

    /// Keep prepared names while selecting policy from the executing handle.
    fn execution_query<'a>(
        &self,
        prepared: &'a PreparedQuery,
    ) -> std::borrow::Cow<'a, PreparedQuery> {
        // A peek: choosing policies must not settle an open transaction's
        // overlay; `inner()` would, on every identity read in the batch.
        let owner = self.inner.published_schema.borrow();
        let schema = self.execution_schema(&owner);
        let names = prepared.schema.as_ref().unwrap_or(&owner);
        let governing = schema.policies_from.as_ref().unwrap_or(&schema);
        let prior = names.policies_from.as_ref().unwrap_or(names);
        if Rc::ptr_eq(prior, governing) {
            return std::borrow::Cow::Borrowed(prepared);
        }
        std::borrow::Cow::Owned(PreparedQuery {
            schema: Some(Rc::new(
                (**names).clone().with_policies_of(governing.clone()),
            )),
            ..prepared.clone()
        })
    }

    pub fn table(&self, table: impl Into<String>) -> Query {
        Query::from(table)
    }

    /// A session write by `author` with the claims bound to it now
    /// ([`Self::set_identity_claims`]), taken once: the write keeps them
    /// whatever is bound later. For a host that binds one set of claims per
    /// account; one serving an account's sessions with different claims at
    /// once names each write's own with [`WriteIdentity::session`].
    pub fn session_as_bound(&self, author: AuthorSubject) -> WriteIdentity {
        let claims = self.inner.claims.borrow().get(&author).cloned();
        WriteIdentity::session(author, claims.unwrap_or_default())
    }

    /// Bind `claims` to `identity`; returns whether they changed.
    ///
    /// The bound claims are one set per account, not per session: binding
    /// replaces whatever another session of the same account bound before.
    /// Reads that name no claims of their own, live subscriptions and
    /// served links use them. Writes never do: a session write carries its
    /// own claims ([`WriteIdentity::session`]), and a host that serves one
    /// set of claims per account takes the bound ones once, when it makes
    /// the write ([`Self::session_as_bound`]). A host serving one account's
    /// sessions with different claims at once binds each session's claims
    /// right before that session's read, and passes them explicitly where
    /// an API takes them.
    pub async fn set_identity_claims(
        &self,
        identity: AuthorSubject,
        claims: BTreeMap<String, Value>,
    ) -> bool {
        let _operation = self.write_operation().await;
        // A peek: a host repeats an identity's claims before each of its
        // writes, and the store gate would undo an open transaction's
        // cached overlay, so its next stage would replay every write it
        // staged so far.
        if self.inner.claims.borrow().get(&identity) == Some(&claims) {
            return false;
        }
        let inner = self.inner.without_overlay();
        inner.claims.borrow_mut().insert(identity, claims);
        inner.refresh_identity(identity).await;
        true
    }

    /// Whether a tick has creator index work to do now (one table's index
    /// to build, or which ones are missing to find): a host that ticks only
    /// when there is work ticks for this too, or an idle store never builds
    /// them.
    pub fn creator_index_pending(&self) -> bool {
        self.creator_index_due_in_ms() == Some(0)
    }

    /// When a tick next has creator index work to do: `None` when it has
    /// none, `Some(0)` when it is due now, else the milliseconds until a
    /// failed step's retry is due. A host that ticks only on demand ticks
    /// then (a timer, a Durable Object's alarm), so an idle store retries
    /// when the retry is due and never sooner.
    pub fn creator_index_due_in_ms(&self) -> Option<u64> {
        self.inner.creator_index_due_in_ms()
    }

    pub async fn tick(&self) -> Result<(), Error> {
        // A due creator step is claimed first: a tick that fails before it
        // reaches the step backs it off as a failed step does, so a host
        // that ticks while work is due does not retry the failure at once.
        let claimed = self.inner.claim_creator_step();
        #[cfg(any(test, feature = "testing"))]
        if let Some(code) = {
            let _operation = self.write_operation().await;
            self.inner.failing_ticks.borrow_mut().pop_front()
        } {
            return Err(Error::new(code, "a tick failure injected by a test"));
        }
        self.inner.wakes.host_ticked();
        self.sync_tick().await?;
        {
            let _operation = self.write_operation().await;
            let conn = {
                let inner = self.inner.without_overlay();
                inner.fan.borrow_mut().collect();
                inner.conn.clone()
            };
            self.inner
                .reclaim_large_values(&conn, RECLAIM_NODES_PER_TICK)
                .await?;
            // After `sync_tick`: every delete accepted so far was fanned
            // out, so a session watching a row is sent its deleted image
            // before the row is purged. This order is the guarantee. A
            // failed pass is logged and backs off, and never fails the tick
            // or holds up the rest of it.
            self.inner.without_overlay().purge_step().await;
        }
        let pumped = self.pump_chunk_store().await;
        // Last, and never failing the tick: a creator index is an
        // optimisation, so its failure is logged and retried later, and
        // holds up no other work. A step that came due during this tick (a
        // write it applied) runs too.
        {
            let _operation = self.write_operation().await;
            let inner = self.inner.without_overlay();
            if claimed || inner.claim_creator_step() {
                inner.build_next_creator_index().await;
            }
        }
        pumped
    }

    /// Fetch the offloaded nodes reads wait on, move settled leaves to the
    /// chunk store and delete reclaimed ones from it ([`crate::chunk_store`]),
    /// unless the host runs that I/O. The fetches run first, so messages
    /// held for those nodes are served before the puts start. A failed
    /// operation is retried next tick; the first failure is returned once
    /// the rest ran.
    async fn pump_chunk_store(&self) -> Result<(), Error> {
        let chunks = self.inner.chunks.clone();
        if chunks.host_io() {
            return Ok(());
        }
        let Some(store) = chunks.store().cloned() else {
            return Ok(());
        };
        let Some(mut io) = self.begin_chunk_io(&chunks, true).await? else {
            return Ok(());
        };
        let wanted = std::mem::take(&mut io.fetch);
        let any = !wanted.is_empty();
        let mut fetched = self.fetch_from(&chunks, &*store, wanted).await;
        if let Some(lease) = &mut io.lease {
            // Fetched (or failed, and asked again by the read that needs it).
            lease.unfetched.clear();
        }
        if any && fetched.is_ok() {
            fetched = self.sync_tick().await;
        }
        let done = io.run(&*store).await;
        let applied = self.end_chunk_io(&chunks, done).await;
        fetched.and(applied)
    }

    /// The next batch of chunk-store work, for a store opened
    /// [`crate::options::DbConfig::with_host_chunk_io`]: `None` while the
    /// last one is out or without a chunk store. Hand what running it came
    /// to back with [`Self::finish_chunk_io`]; a batch dropped instead ends
    /// there, and its work goes to the next one.
    pub async fn take_chunk_io(&self) -> Result<Option<crate::chunk_store::ChunkIo>, Error> {
        self.take_host_chunk_io(true).await
    }

    /// [`Self::take_chunk_io`] with no fetches in it: for a host whose
    /// fetches back off after failing ([`Self::take_chunk_fetches`]), so
    /// its uploads go on meanwhile without asking the store again for what
    /// it failed to give. The reads refused for those stay refused.
    pub async fn take_chunk_io_holding_fetches(
        &self,
    ) -> Result<Option<crate::chunk_store::ChunkIo>, Error> {
        self.take_host_chunk_io(false).await
    }

    async fn take_host_chunk_io(
        &self,
        fetches: bool,
    ) -> Result<Option<crate::chunk_store::ChunkIo>, Error> {
        let chunks = self.inner.chunks.clone();
        if !chunks.host_io() {
            return Err(not_host_run());
        }
        if chunks.store().is_none() {
            return Ok(None);
        }
        self.begin_chunk_io(&chunks, fetches).await
    }

    /// The offloaded nodes reads wait on, to fetch beside the batch that is
    /// out (or backing off) so they do not wait for its uploads: `None`
    /// when no read waits. Hand what running it came to back with
    /// [`Self::finish_chunk_fetches`]. A node a read waits on is
    /// referenced, so no delete in the batch removes it. Dropped instead,
    /// its nodes are wanted again. A node a fetch is already out for, in
    /// either lane, is not fetched again.
    ///
    /// The fetches that failed last are asked again here, as by the next
    /// batch: a host backing its fetches off takes these only once the
    /// wait is over.
    pub async fn take_chunk_fetches(&self) -> Result<Option<crate::chunk_store::ChunkIo>, Error> {
        let _operation = self.write_operation().await;
        let chunks = self.inner.chunks.clone();
        if !chunks.host_io() {
            return Err(not_host_run());
        }
        if chunks.store().is_none() {
            return Ok(None);
        }
        if chunks.clear_failed() {
            let inner = self.inner.without_overlay();
            inner.retry_awaiting().await;
            inner.retry_store_failed_pulls();
        }
        let wanted = chunks.take_fetch();
        if wanted.is_empty() {
            return Ok(None);
        }
        let mut io = crate::chunk_store::ChunkIo::unleased(wanted.clone());
        io.refetch = Some(crate::chunk_store::Refetch {
            chunks: std::sync::Arc::downgrade(&chunks),
            unfetched: wanted,
        });
        Ok(Some(io))
    }

    /// Install fetches [`Self::take_chunk_fetches`] handed out, and serve
    /// the messages held for them. Reads of a node the store failed to
    /// answer are refused with why until the next batch starts; the first
    /// failure is returned. Anything else is refused.
    pub async fn finish_chunk_fetches(
        &self,
        mut done: crate::chunk_store::ChunkIoDone,
    ) -> Result<(), Error> {
        let chunks = self.inner.chunks.clone();
        if !chunks.host_io() {
            return Err(not_host_run());
        }
        let ours = done.io.refetch.as_ref().is_some_and(|refetch| {
            std::ptr::eq(refetch.chunks.as_ptr(), std::sync::Arc::as_ptr(&chunks))
        });
        if !ours
            || done.io.lease.is_some()
            || !done.io.puts.is_empty()
            || !done.io.deletes.is_empty()
        {
            return Err(Error::new(
                ErrorCode::Protocol,
                "chunk I/O: these are not fetches this store handed out",
            ));
        }
        // Answered: nothing goes back to the wanted nodes.
        if let Some(mut refetch) = done.io.refetch.take() {
            refetch.unfetched.clear();
        }
        let mut first = None;
        self.install_fetched(&chunks, &done.io.fetch, done.fetched, true, &mut first)
            .await;
        self.sync_tick().await?;
        first.map_or(Ok(()), Err)
    }

    /// Apply a batch [`Self::take_chunk_io`] handed out: fetched nodes are
    /// installed and the reads and requests waiting on them run again,
    /// moved leaves leave SQLite, deleted ones leave the queue. Failed
    /// operations are retried in a later batch; the first failure is
    /// returned once the rest are applied. A batch this store did not hand
    /// out, or not the one out now, is refused.
    pub async fn finish_chunk_io(
        &self,
        done: crate::chunk_store::ChunkIoDone,
    ) -> Result<(), Error> {
        let chunks = self.inner.chunks.clone();
        if !chunks.host_io() {
            return Err(not_host_run());
        }
        let outstanding = chunks.outstanding();
        let ours = done.io.lease.as_ref().is_some_and(|lease| {
            std::ptr::eq(lease.chunks.as_ptr(), std::sync::Arc::as_ptr(&chunks))
                && Some(lease.batch) == outstanding
        });
        if !ours {
            return Err(Error::new(
                ErrorCode::Protocol,
                match outstanding {
                    None => "chunk I/O: no batch is out to finish",
                    Some(_) => "chunk I/O: this is not the batch that is out",
                },
            ));
        }
        self.end_chunk_io(&chunks, done).await
    }

    /// Start a batch: what reads wait on, and (between SQLite transactions,
    /// so the mark that a put may have landed is durable before it does)
    /// settled leaves to put and reclaimed ones to delete.
    /// `fetches: false` leaves what reads wait on, and the last failed
    /// fetches, for later.
    async fn begin_chunk_io(
        &self,
        chunks: &std::sync::Arc<crate::large::Chunks>,
        fetches: bool,
    ) -> Result<Option<crate::chunk_store::ChunkIo>, Error> {
        let _operation = self.write_operation().await;
        // The last batch's failed fetches are asked again: results that
        // were refused for them run again, and want what they still lack
        // in this batch.
        if fetches && chunks.outstanding().is_none() && chunks.clear_failed() {
            let inner = self.inner.without_overlay();
            inner.retry_awaiting().await;
            inner.retry_store_failed_pulls();
        }
        let Some((batch, fetch)) = chunks.begin_fetch(fetches) else {
            return Ok(None);
        };
        // From here the lease ends the batch however this returns.
        let lease = crate::chunk_store::Lease {
            chunks: std::sync::Arc::downgrade(chunks),
            batch,
            unfetched: fetch.clone(),
        };
        let mut io = crate::chunk_store::ChunkIo::unleased(fetch);
        io.lease = Some(lease);
        if chunks.offload_store().is_some() {
            let inner = self.inner.without_overlay();
            if inner.conn.is_autocommit() {
                io.puts =
                    crate::large::begin_offload(&inner.conn, CHUNK_STORE_NODES_PER_TICK).await?;
            }
            io.deletes =
                crate::large::pending_deletes(&inner.conn, CHUNK_STORE_NODES_PER_TICK).await?;
        }
        Ok(Some(io))
    }

    /// End a batch [`Self::begin_chunk_io`] started, once it is applied.
    async fn end_chunk_io(
        &self,
        chunks: &crate::large::Chunks,
        mut done: crate::chunk_store::ChunkIoDone,
    ) -> Result<(), Error> {
        let lease = done.io.lease.take();
        let applied = self.apply_chunk_io(chunks, done).await;
        if let Some(mut lease) = lease {
            // Fetches that failed are asked again by the reads that need them.
            lease.unfetched.clear();
        }
        applied
    }

    async fn apply_chunk_io(
        &self,
        chunks: &crate::large::Chunks,
        done: crate::chunk_store::ChunkIoDone,
    ) -> Result<(), Error> {
        let crate::chunk_store::ChunkIoDone {
            io,
            fetched,
            put,
            deleted,
        } = done;
        let mut first = None;
        let mut fetch_failed = None;
        let any = !io.fetch.is_empty();
        if any {
            self.install_fetched(chunks, &io.fetch, fetched, true, &mut fetch_failed)
                .await;
        }
        {
            let _operation = self.write_operation().await;
            let inner = self.inner.without_overlay();
            if !io.puts.is_empty() {
                inner
                    .conn
                    .clone()
                    .scope("jazz_lv_offloaded", async |conn| {
                        for ((key, _), put) in io.puts.iter().zip(put) {
                            match put {
                                Ok(()) => crate::large::offloaded(conn, key).await?,
                                Err(error) => {
                                    first.get_or_insert(error);
                                }
                            }
                        }
                        Ok(())
                    })
                    .await?;
            }
            if !io.deletes.is_empty() {
                inner
                    .conn
                    .clone()
                    .scope("jazz_lv_deleted", async |conn| {
                        for (key, done) in io.deletes.iter().zip(deleted) {
                            match done {
                                Ok(()) => crate::large::deleted(conn, key).await?,
                                Err(error) => {
                                    first.get_or_insert(error);
                                }
                            }
                        }
                        Ok(())
                    })
                    .await?;
            }
        }
        if any {
            // Messages held for those nodes are served now, not a tick
            // later: with them, or refused with why they could not be.
            self.sync_tick().await?;
        }
        fetch_failed.or(first).map_or(Ok(()), Err)
    }

    /// Install what the chunk store answered for `wanted`; reads waiting
    /// on those nodes run again. For the host's batch (`refuse`), reads of
    /// a node it failed to fetch are refused with why until the next batch,
    /// rather than waiting on it; a read that fetched itself gets the error
    /// back directly.
    async fn install_fetched(
        &self,
        chunks: &crate::large::Chunks,
        wanted: &[jazz_types::large_values::chunks::ChunkRequest],
        answers: Vec<Result<Option<bytes::Bytes>, Error>>,
        refuse: bool,
        first: &mut Option<Error>,
    ) {
        let _operation = self.write_operation().await;
        for (request, answer) in wanted.iter().zip(answers) {
            if let Err(error) = answer.and_then(|bytes| chunks.install_from_store(request, bytes)) {
                if refuse {
                    chunks.fetch_failed(request, error.clone());
                }
                first.get_or_insert(error);
            }
        }
        chunks.landed(wanted);
        self.inner.without_overlay().retry_awaiting().await;
    }

    /// Fetch `wanted` from the chunk store and install it.
    async fn fetch_from(
        &self,
        chunks: &crate::large::Chunks,
        store: &dyn crate::chunk_store::ChunkStore,
        wanted: Vec<jazz_types::large_values::chunks::ChunkRequest>,
    ) -> Result<(), Error> {
        if wanted.is_empty() {
            return Ok(());
        }
        // Dropped before the answer, the nodes are wanted again: no fetch
        // is out for them any more.
        struct Out<'a>(
            &'a crate::large::Chunks,
            Option<Vec<jazz_types::large_values::chunks::ChunkRequest>>,
        );
        impl Drop for Out<'_> {
            fn drop(&mut self) {
                if let Some(requests) = self.1.take() {
                    self.0.want_again(requests);
                }
            }
        }
        let mut out = Out(chunks, Some(wanted.clone()));
        let done = crate::chunk_store::ChunkIo::unleased(wanted)
            .run(store)
            .await;
        out.1 = None;
        let mut first = None;
        self.install_fetched(chunks, &done.io.fetch, done.fetched, false, &mut first)
            .await;
        first.map_or(Ok(()), Err)
    }

    /// [`Self::fetching`] over a fresh copy of `arg` per attempt; without a
    /// chunk store `arg` is not copied.
    async fn fetching_with<A: Clone, T>(
        &self,
        rows: &[[u8; 16]],
        arg: A,
        attempt: impl AsyncFn(A) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // A peek: the store gate would undo a transaction's cached overlay.
        if self.inner.chunks.store().is_none() {
            let _operation = self
                .wait_for_rows(self.write_operation().await, rows)
                .await?;
            return attempt(arg).await;
        }
        self.fetching(rows, async || attempt(arg.clone()).await)
            .await
    }

    /// Run `attempt` until it no longer waits on offloaded nodes that only
    /// an asynchronous chunk store can answer, fetching them in between.
    /// Without such a store (or while a tick's fetch runs) a wait is the
    /// usual missing-chunks error.
    async fn fetching<T>(
        &self,
        rows: &[[u8; 16]],
        mut attempt: impl AsyncFnMut() -> Result<T, Error>,
    ) -> Result<T, Error> {
        loop {
            let result = {
                let _operation = self
                    .wait_for_rows(self.write_operation().await, rows)
                    .await?;
                attempt().await
            };
            match result {
                Err(error) if crate::large::is_missing(&error) => {
                    let chunks = self.inner.chunks.clone();
                    let Some(store) = chunks.store().cloned().filter(|_| chunks.has_fetch()) else {
                        return Err(error);
                    };
                    if chunks.host_io() {
                        if self.defer_fetches {
                            // The host's fetch lane reads them, off this
                            // thread and with its backoff.
                            return Err(error);
                        }
                        // Beside the host's batch, which may be out: a
                        // node a read waits on is referenced, so no
                        // delete in that batch removes it.
                        let wanted = chunks.take_fetch();
                        if wanted.is_empty() {
                            return Err(error);
                        }
                        self.fetch_from(&chunks, &*store, wanted).await?;
                        continue;
                    }
                    let Some((batch, wanted)) = chunks.begin_fetch(true) else {
                        return Err(error);
                    };
                    // Ends the batch even if this future is dropped.
                    let _lease = crate::chunk_store::Lease {
                        chunks: std::sync::Arc::downgrade(&chunks),
                        batch,
                        unfetched: Vec::new(),
                    };
                    self.fetch_from(&chunks, &*store, wanted).await?;
                }
                result => return result,
            }
        }
    }

    /// From now on, a write may hold the variants `kept` names for its
    /// table and column (by the names the write's schema gives them)
    /// though its schema does not declare them, as rows a lens or merge
    /// carries already can; any other undeclared name is still refused.
    /// Only for importing rows another store kept: alpha.59 keeps a
    /// variant a later schema removed in rows written before, and the
    /// import names the variants its earlier versions declared.
    #[doc(hidden)]
    pub fn keep_variants_for_import(&self, kept: BTreeMap<(String, String), BTreeSet<String>>) {
        self.inner.kept_variants.replace(kept);
    }

    /// Tests only: how long this relay holds a commit built on another
    /// session's that never reached it, instead of [`sync::BASE_WAIT`]. A
    /// wait already running starts again, so zero ends it at the next tick.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_base_wait_for_test(&self, wait: std::time::Duration) {
        self.inner.base_wait.set(wait);
        for session in self.inner.sessions.borrow_mut().iter_mut() {
            session.base_waits.clear();
        }
    }

    /// Run this store's wall clock at `ms` (Unix ms) from now on, or the
    /// real one again for `None`: what tests of time-ordered writes set
    /// instead of sleeping.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn set_clock_for_test(&self, ms: Option<i64>) {
        self.inner.clock_for_test.set(ms);
    }

    /// Let text merges take `budget` diff steps: what tests of a merge past
    /// its budget set instead of merging very large rewrites.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn set_merge_budget_for_test(&self, budget: u64) {
        self.inner.merge_budget.set(budget);
    }

    /// The versions open serializable transaction `id` recorded its reads
    /// at, each pending one with the writer it names: what its commit is
    /// validated by.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn read_set_for_test(
        &self,
        id: OpenTransactionId,
    ) -> Vec<(RowUuid, Pos, Option<([u8; 16], u64)>)> {
        match self.inner.batches.borrow().get(&id) {
            Some(Batch {
                kind: BatchKind::Serializable { reads, .. },
                ..
            }) => reads
                .iter()
                .flat_map(|read| read.rows.iter())
                .map(|&(row, (at, writer))| (row, at, writer))
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Set this store's last commit HLC, as if it had handed out `hlc`.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn set_hlc_for_test(&self, hlc: u64) {
        self.inner.hlc_last.set(hlc);
    }

    /// Make the next `passes` purge passes fail, as a storage failure
    /// would: the tick's handling of it is exercised without breaking the
    /// store.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn fail_next_purges_for_test(&self, passes: usize) {
        self.inner.failing_purges.set(passes);
    }

    /// Make the next ticks fail with `codes`, in order, before doing any
    /// work: a tick driver's failure handling is exercised without
    /// breaking the store.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn fail_next_ticks_for_test(&self, codes: impl IntoIterator<Item = ErrorCode>) {
        self.inner.failing_ticks.borrow_mut().extend(codes);
    }

    /// Fail the next `pulls` pulls replicas send this store with a storage
    /// error before they read anything, as a store that cannot read its
    /// file would.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn fail_next_pulls_for_test(&self, pulls: usize) {
        self.inner.failing_pulls.set(pulls);
    }

    /// Make the next parked permission preflight a waiter seals
    /// (`Db::permission_advice`) yield once mid-seal: taken from the parked
    /// ones, not yet sealed or sent. Single-threaded storage never yields
    /// there; a host whose storage does can drop or cancel the waiter then.
    #[cfg(all(feature = "e2ee-client", any(test, feature = "testing")))]
    #[doc(hidden)]
    pub fn pause_next_advice_seal_for_test(&self) {
        self.inner.pausing_advice_seal.set(true);
    }

    /// Where the current schema stores `table`'s `column`: (stored table,
    /// stored column), the names a hand-built replicated write uses.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn stored_column_for_test(&self, table: &str, column: &str) -> (String, String) {
        let inner = &self.inner;
        let owner_schema = inner.owner();
        let table = owner_schema
            .table(table)
            .expect("a table of the current schema");
        (table.stored.clone(), table.stored_name(column).to_owned())
    }

    /// Whether any admitted version has a table named `logical`: the
    /// admitted versions, not the owner's schema, which a running server
    /// keeps at its first while deployments admit later versions.
    pub fn admits_table(&self, logical: &str) -> bool {
        self.inner.names().stored_table_of(logical).is_some()
    }

    /// Whether the store holds any live row, on any branch, of the table
    /// the admitted versions name `logical` (false when none names it):
    /// the admitted versions, as [`Db::admits_table`], so a table a later
    /// deployment admitted is seen while the owner's schema stays at its
    /// first.
    pub async fn holds_live_rows(&self, logical: &str) -> Result<bool, Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let Some(stored) = inner.names().stored_table_of(logical).map(str::to_owned) else {
            return Ok(false);
        };
        let sql = format!(
            "SELECT 1 FROM {} WHERE (_state & {STATE_DELETED}) = 0 LIMIT 1",
            quote(&stored)
        );
        match inner
            .conn
            .cached_row(&sql, crate::storage::params![], |r| r.get::<_, i64>(0))
            .await
        {
            Ok(_) => Ok(true),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(false),
            Err(error) => Err(storage(error)),
        }
    }

    /// Whether the store holds a live row `row` of the table the admitted
    /// versions name `logical`, wherever the owner's schema stands.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub async fn holds_row_for_test(&self, logical: &str, row: RowUuid) -> Result<bool, Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let Some(stored) = inner.names().stored_table_of(logical).map(str::to_owned) else {
            return Ok(false);
        };
        Ok(matches!(
            inner.existing(&stored, row, &[]).await?,
            Some((_, false))
        ))
    }

    /// Diagnostics: the values this store's large-value edits derived and
    /// the prepared trees whose nodes are pending, still held for the write
    /// being applied (none between writes).
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub async fn derived_for_test(&self) -> (usize, usize) {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        (
            inner.derived.borrow().len(),
            inner.pending_nodes.borrow().len(),
        )
    }

    /// Diagnostics: stored large-value nodes, and roots referenced by cells.
    #[doc(hidden)]
    pub async fn large_value_nodes_for_test(&self) -> Result<(u64, u64), Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        inner
            .conn
            .cached_row(
                "SELECT (SELECT count(*) FROM _jazz_lv_node), \
                 (SELECT count(*) FROM _jazz_lv_root WHERE refs > 0)",
                [],
                |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)),
            )
            .await
            .map_err(storage)
    }

    /// Diagnostics: stored large-value nodes whose bytes live only in the
    /// chunk store.
    #[doc(hidden)]
    pub async fn offloaded_large_value_nodes_for_test(&self) -> Result<u64, Error> {
        let _operation = self.write_operation().await;
        self.inner
            .without_overlay()
            .conn
            .cached_row(
                "SELECT count(*) FROM _jazz_lv_node WHERE length(bytes) = 0",
                [],
                |r| r.get::<_, i64>(0).map(|n| n as u64),
            )
            .await
            .map_err(storage)
    }

    /// Diagnostics: views governed by a bundle or another schema's
    /// policies this store built (each pinned or governed handle reuses
    /// one built from the same inputs).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn governed_view_builds_for_test(&self) -> u64 {
        self.inner.governed_builds.get()
    }

    /// Diagnostics: large-value reclaim passes this store ran (passes that
    /// found work and opened their transaction).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn large_value_reclaim_passes_for_test(&self) -> u64 {
        self.inner.reclaim_passes.get()
    }

    /// Diagnostics: (epochs, encoded edit bytes they hold).
    #[doc(hidden)]
    pub async fn large_value_epochs_for_test(&self) -> Result<(u64, u64), Error> {
        let _operation = self.write_operation().await;
        self.inner
            .without_overlay()
            .conn
            .cached_row(
                "SELECT count(*), coalesce(sum(length(edits)), 0) FROM _jazz_lv_epoch",
                [],
                |r| Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64)),
            )
            .await
            .map_err(storage)
    }

    /// Roll back the open SQLite transaction behind the database's back, as
    /// SQLite itself does after some errors (a full disk, an I/O error).
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    pub async fn rollback_sqlite_transaction_for_test(&self) {
        let _operation = self.write_operation().await;
        self.inner
            .as_ref()
            .conn
            .execute_batch("ROLLBACK")
            .await
            .expect("an open SQLite transaction");
    }

    pub async fn close(&self) -> Result<(), Error> {
        self.tick().await
    }

    /// Permanently stop admitting application row mutations in this runtime
    /// and all its schema views. New transactions, further staging, stream
    /// pushes and commits return a storage error, including transactions
    /// opened before this fence was set.
    ///
    /// Reads, transaction abandonment, stream aborts and ordinary sync/cleanup
    /// ticks remain available so already committed writes can settle. This is
    /// an in-memory shutdown phase, not a stored policy or storage retirement;
    /// a new storage owner starts with mutation admission open.
    pub fn stop_mutation_admission(&self) {
        self.inner.mutation_admission_closed.set(true);
    }

    // ---- preparation ----------------------------------------------------

    /// Diagnostics: the compiled SQL of a read and SQLite's query plan for
    /// it. The basis for future index suggestions.
    #[doc(hidden)]
    pub async fn explain_query_plan(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
    ) -> Result<(String, String), Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let compiled = inner.compile(
            prepared,
            identity,
            &ReadSpec::default(),
            inner.read_namespace(prepared).await?,
        )?;
        let mut statement = inner
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", compiled.sql), false)
            .map_err(storage)?;
        let mut rows = statement
            .query_map(params_from_iter(compiled.params.iter()), |r| {
                r.get::<_, String>(3)
            })
            .await
            .map_err(storage)?;
        let mut plan = Vec::new();
        while let Some(row) = rows.next().await {
            plan.push(row.map_err(storage)?);
        }
        Ok((compiled.sql.clone(), plan.join(" | ")))
    }

    /// Diagnostics for the Inspector's `explain`: for each of `rows` of
    /// `table` (current, not deleted), which of its read policy's clauses
    /// hold for `author` with `claims` (as bound to an identity: see
    /// [`crate::binding_args::policy_claims`]). The clauses are the arms of the
    /// policy's top-level `Or` (one clause when it is not an `Or`); none when
    /// the table has no read policy, which denies every row. The policy is
    /// the one reads are judged by (an older schema's rows by the current
    /// schema's policies). Answers the number of clauses and, for each row
    /// found (current, not deleted), whether each holds. Branched tables are
    /// not supported yet.
    #[doc(hidden)]
    pub async fn explain_read_clauses(
        &self,
        table: &str,
        rows: &[RowUuid],
        author: AuthorSubject,
        claims: BTreeMap<String, Value>,
    ) -> Result<(usize, Vec<(RowUuid, Vec<bool>)>), Error> {
        let _operation = self.write_operation().await;
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let table = active_schema.table(table)?;
        if !table.branch_by.is_empty() {
            return Err(unsupported("explain for a table with branches"));
        }
        // As `Ctx::under_policy_schema` judges reads: by the schema whose
        // policies govern this table's rows.
        let governing = match active_schema.policies_from.as_deref() {
            None => Some(table),
            Some(current) => current.by_stored(&table.stored),
        };
        let clauses: Vec<PolicyExpr> = match governing.and_then(|t| t.policy(Operation::Select)) {
            None => Vec::new(),
            Some(PolicyExpr::Or(exprs)) => exprs.clone(),
            Some(policy) => vec![policy.clone()],
        };
        if rows.is_empty() {
            return Ok((clauses.len(), Vec::new()));
        }
        let session = Session::for_author(author, claims);
        let binding = BTreeMap::new();
        let none = Session::default();
        let mut ctx = Ctx::new(&active_schema, None, &none, &binding).with_namespace(
            inner
                .identity_namespace(active_schema.policy_schema())
                .await?,
        );
        let mut columns = Vec::with_capacity(clauses.len());
        for clause in &clauses {
            let condition = ctx.policy_clause(Some(clause), table, "a", &session)?;
            columns.push(format!(", COALESCE({condition}, 0)"));
        }
        let source = ctx.source(table)?;
        let mut params = ctx.params;
        let mut ids = Vec::with_capacity(rows.len());
        for row in rows {
            params.push(Sql::Blob(row.0.as_bytes().to_vec()));
            ids.push(format!("?{}", params.len()));
        }
        let sql = format!(
            "SELECT a.id{} FROM {source} AS a WHERE a.id IN ({}) AND (a._state & {STATE_DELETED}) = 0",
            columns.concat(),
            ids.join(", "),
        );
        let mut statement = inner.conn.prepare(&sql, false).map_err(storage)?;
        let count = clauses.len();
        let mut found = statement
            .query_map(params_from_iter(params.iter()), |r| {
                let id: Vec<u8> = r.get(0)?;
                let mut holds = Vec::with_capacity(count);
                for index in 0..count {
                    holds.push(r.get::<_, i64>(index + 1)? != 0);
                }
                Ok((id, holds))
            })
            .await
            .map_err(storage)?;
        let mut answer = Vec::new();
        while let Some(row) = found.next().await {
            let (id, holds) = row.map_err(storage)?;
            let id: [u8; 16] = id
                .try_into()
                .map_err(|_| crate::values::query_error("a row id is not 16 bytes"))?;
            answer.push((RowUuid::from_bytes(id), holds));
        }
        Ok((count, answer))
    }

    /// Text merges that ran past [`jazz_text::MERGE_WORK_BUDGET`] since the
    /// last call, so the incoming write stood as sent and the held value's
    /// concurrent edits left the current text (history keeps them), and
    /// how many more there were than the list keeps. Hosts call it after
    /// ticking and report them.
    pub fn take_merge_fallbacks(&self) -> (Vec<MergeFallback>, u64) {
        let mut fallbacks = self.inner.merge_fallbacks.borrow_mut();
        (
            std::mem::take(&mut fallbacks.kept),
            std::mem::take(&mut fallbacks.dropped),
        )
    }

    /// Query shapes that ran at or over the slow-query threshold since
    /// the last call, slowest total first, and how many further shapes the
    /// window had no room for. See [`crate::slow`].
    pub fn take_slow_queries(&self) -> (Vec<crate::slow::SlowQuery>, u64) {
        self.inner.slow.borrow_mut().take()
    }

    /// The slow-query report due now: one line per shape that ran slow
    /// since the last report, naming `app`. The first slow query is
    /// reported at once, later ones at most every ten seconds. Between
    /// reports this returns an empty list. Hosts call it after
    /// ticking and write the lines where they report problems.
    pub fn take_slow_query_report(&self, app: Option<&str>) -> Vec<String> {
        self.take_due_slow_queries()
            .map(|(shapes, dropped)| crate::slow::report_lines(&shapes, dropped, app))
            .unwrap_or_default()
    }

    /// [`Db::take_slow_queries`] when a report is due (as
    /// [`Db::take_slow_query_report`] times it), for a host that reports
    /// the shapes itself; `None` in between.
    pub fn take_due_slow_queries(&self) -> Option<(Vec<crate::slow::SlowQuery>, u64)> {
        self.inner.slow.borrow_mut().take_due()
    }

    /// Record query runs taking at least `threshold` (`None`: none).
    /// Defaults to [`crate::slow::DEFAULT_SLOW_QUERY_THRESHOLD`].
    pub fn set_slow_query_threshold(&self, threshold: Option<std::time::Duration>) {
        self.inner.slow.borrow_mut().set_threshold(threshold);
    }

    /// How many changed rows a subscription's undelivered deltas may hold
    /// before they are coalesced into one reset of its current result
    /// (marked `coalesced`), for reads that set no
    /// [`ReadOpts::backlog_rows`]. Defaults to
    /// [`fanout::DEFAULT_SUBSCRIPTION_BACKLOG_LIMIT`]. It cannot be turned
    /// off: a reader that stops reading holds at most this many changed
    /// rows plus its result, however fast others write.
    pub fn set_subscription_backlog_limit(&self, limit: std::num::NonZeroUsize) {
        self.inner.backlog_limit.set(Some(limit));
    }

    /// Diagnostics: SQLite's query plan for the INSERT check a commit
    /// would run on `row` of `table` as `author`, with `grounded` rows of
    /// that table overlaid as a later grounding round sees them.
    #[doc(hidden)]
    pub async fn explain_write_check_plan(
        &self,
        table: &str,
        row: RowUuid,
        author: AuthorSubject,
        grounded: &[RowUuid],
    ) -> Result<String, Error> {
        let _operation = self.write_operation().await;
        let active_schema = self.operation_schema();
        let ids = grounded.iter().map(|id| *id.0.as_bytes()).collect();
        let inner = self.inner.without_overlay();
        let stored = active_schema.table(table)?.stored.clone();
        let overlay = CutOverlay::Grounded(Arc::new(BTreeMap::from([(stored, ids)])));
        inner
            .explain_write_check(
                &active_schema,
                table,
                row,
                &Principal::registered(author),
                overlay,
            )
            .await
    }

    /// Diagnostics: SQLite's query plan for the INSERT check of `row` of
    /// `table` as `author` against a unit's post-state (every row the unit
    /// wrote but `row`), as the post-state pass runs it.
    #[doc(hidden)]
    pub async fn explain_post_state_check_plan(
        &self,
        table: &str,
        row: RowUuid,
        author: AuthorSubject,
    ) -> Result<String, Error> {
        let _operation = self.write_operation().await;
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let stored = active_schema.table(table)?.stored.clone();
        let overlay = CutOverlay::Except {
            table: stored,
            row: *row.0.as_bytes(),
            key: Vec::new(),
        };
        inner
            .explain_write_check(
                &active_schema,
                table,
                row,
                &Principal::registered(author),
                overlay,
            )
            .await
    }

    /// Decode the client query and prepare it against the executing schema.
    pub fn prepare_client_query(&self, bytes: &[u8]) -> Result<PreparedQuery, Error> {
        let query = jazz_model::query::decode_client_query_postcard(bytes)
            .map_err(|error| crate::values::query_error(format!("undecodable query: {error}")))?;
        self.prepare_query(&query)
    }

    pub fn prepare_query(&self, query: &Query) -> Result<PreparedQuery, Error> {
        self.prepare_query_bound(query, BTreeMap::new())
    }

    pub fn prepare_query_bound(
        &self,
        query: &Query,
        binding: BTreeMap<String, Value>,
    ) -> Result<PreparedQuery, Error> {
        let schema = self.execution_schema(&self.inner.published_schema.borrow());
        query
            .validate_cursor_shape()
            .map_err(|e| crate::values::query_error(e.to_string()))?;
        let mut validated = self.inner.validated_shapes.borrow_mut();
        let normalized = normalize_relation(query, &schema)?;
        let query = normalized.as_ref().unwrap_or(query);
        // Encrypted equality filters become token filters before anything
        // validates, stores or uploads the query.
        let (physical, planned) = self.inner.plan_query(&schema, query)?;
        let query = physical.as_ref();
        // `schema.version` is `schema.jazz.version_id()`, kept when the
        // schema was built: computing it hashes the whole schema.
        debug_assert_eq!(schema.version, schema.jazz.version_id());
        let mut shape = format!("{query:?}{:?}", schema.version);
        // The held epochs a rewritten query's tokens were computed for: a
        // new one is a new query, even offline, where its text is the same.
        // So is a new residual: its filter and window are not in the text.
        if let Some(planned) = &planned {
            shape.push_str(&format!("{:?}{:?}", planned.epochs, planned.residual_key));
        }
        let shape = jazz_types::sha256::hash(shape.as_bytes());
        let bound = jazz_types::sha256::hash(format!("{binding:?}").as_bytes());
        let key = (short(shape), short(bound));
        if !validated.contains(&key) {
            // Validate: tables, columns, parameters, supported forms, and
            // every relation as its reads will compile it. Read options are
            // not known yet: validate the widest read (deleted rows
            // included, so their metadata columns are accepted). Once per
            // shape: reads, fanout and paging don't validate again.
            let session = Session::system();
            Ctx::new(&schema, None, &session, &binding).compile_query(query, true)?;
            Ctx::new(&schema, None, &session, &binding).validate_prepared(query)?;
            if validated.len() >= VALIDATED_SHAPES_MAX {
                validated.clear();
            }
            validated.insert(key);
        }
        Ok(PreparedQuery {
            query: physical.into_owned(),
            binding,
            shape: Shape(short(shape)),
            binding_id: Binding(short(bound)),
            request_claims: None,
            schema: self.view.clone(),
            planned,
        })
    }

    // ---- reads ----------------------------------------------------------

    pub async fn all(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
    ) -> Result<Vec<CurrentRow>, Error> {
        check_as_of_query(&prepared.query, &opts)?;
        self.fetching(&[], async || {
            let inner = self.inner.without_overlay();
            inner
                .run_for_reader(prepared, None, &ReadSpec::of(&opts, inner).await?, false)
                .await
        })
        .await
    }

    /// [`Db::all`] as a strict read: one a write is built on, which fails
    /// rather than leave out a row the encryption hooks cannot open
    /// (protocol §4.4).
    pub async fn all_strict(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
    ) -> Result<Vec<CurrentRow>, Error> {
        check_as_of_query(&prepared.query, &opts)?;
        self.fetching(&[], async || {
            let inner = self.inner.without_overlay();
            inner
                .run_for_reader(prepared, None, &ReadSpec::of(&opts, inner).await?, true)
                .await
        })
        .await
    }

    /// A one-shot read with array relations nested in their parents' cells,
    /// as a subscription nests them: roots and related rows alike read as
    /// `identity` (its read policy applies to both; `None`: unchecked), at
    /// the one read position `opts` gives.
    pub async fn all_nested(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
        identity: Option<AuthorSubject>,
    ) -> Result<Vec<CurrentRow>, Error> {
        check_as_of_query(&prepared.query, &opts)?;
        self.fetching(&[], async || {
            // Resolved on every attempt: a chunk wait may outlive a policy
            // revision.
            let prepared = match identity {
                Some(_) => self.execution_query(prepared),
                None => std::borrow::Cow::Borrowed(prepared),
            };
            let inner = self.inner.without_overlay();
            let read = ReadSpec::of(&opts, inner).await?;
            let roots = inner
                .run_for_reader(&prepared, identity, &read, false)
                .await?;
            inner
                .nest_relations(&prepared, identity, &read, roots)
                .await
        })
        .await
    }

    /// Root rows with each array relation nested in a cell under its
    /// column name. Related rows are read
    /// without a policy check, at the default read spec: to read them as an
    /// identity, use [`Db::all_nested`].
    pub async fn nest_relations(
        &self,
        prepared: &PreparedQuery,
        roots: Vec<CurrentRow>,
    ) -> Result<Vec<CurrentRow>, Error> {
        let _operation = self.write_operation().await;
        self.inner
            .without_overlay()
            .nest_relations(prepared, None, &ReadSpec::default(), roots)
            .await
    }

    /// A read of the store as it is.
    pub async fn read(&self, prepared: &PreparedQuery) -> Result<Vec<CurrentRow>, Error> {
        let _operation = self.write_operation().await;
        self.inner
            .without_overlay()
            .run_for_reader(prepared, None, &ReadSpec::default(), false)
            .await
    }

    pub async fn all_for_identity(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
        identity: AuthorSubject,
    ) -> Result<Vec<CurrentRow>, Error> {
        check_as_of_query(&prepared.query, &opts)?;
        let _operation = self.write_operation().await;
        let prepared = self.execution_query(prepared);
        let inner = self.inner.without_overlay();
        inner
            .run_for_reader(
                &prepared,
                Some(identity),
                &ReadSpec::of(&opts, inner).await?,
                false,
            )
            .await
    }

    pub async fn all_result_tree(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
    ) -> Result<ResultTree, Error> {
        check_as_of_query(&prepared.query, &opts)?;
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let read = ReadSpec::of(&opts, inner).await?;
        let roots = inner.run_for_reader(prepared, None, &read, false).await?;
        let mut run = RelationRun::new(
            inner,
            prepared,
            None,
            &read,
            inner.read_namespace(prepared).await?,
        );
        let tree = inner
            .nest(
                &mut run,
                &prepared.query.table,
                &prepared.query.array_subqueries,
                roots,
            )
            .await?;
        Ok(ResultTree { roots: tree })
    }

    // ---- subscriptions --------------------------------------------------

    pub async fn subscribe(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
    ) -> Result<SubscriptionStream<Driver>, Error> {
        self.open_subscription(prepared, None, opts, false).await
    }

    pub async fn subscribe_for_identity(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
        identity: AuthorSubject,
    ) -> Result<SubscriptionStream<Driver>, Error> {
        self.open_subscription(prepared, Some(identity), opts, false)
            .await
    }

    /// Restore a reader's watches; its first matching change emits a full opening.
    pub async fn restore_subscription_for_identity(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
        identity: AuthorSubject,
    ) -> Result<SubscriptionStream<Driver>, Error> {
        self.open_subscription(prepared, Some(identity), opts, true)
            .await
    }

    /// On a client a subscription also attaches remotely (unless
    /// LocalOnly); its opening is withheld while it waits for the server
    /// (the Remote tier, or `FirstLoad::WaitForRemote` with a non-zero wait
    /// while the link could answer), and its deltas report whether the
    /// server answered.
    async fn open_subscription(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        opts: ReadOpts,
        dormant: bool,
    ) -> Result<SubscriptionStream<Driver>, Error> {
        if opts.as_of.is_some() {
            return Err(Error::new(
                ErrorCode::Query,
                "A read as of a past time is a one-shot read: subscriptions cannot read as of \
                 a time",
            ));
        }
        let _operation = self.write_operation().await;
        let read = ReadSpec::of(&opts, self.inner.without_overlay()).await?;
        let client = self.is_client();
        let non_durable = self.inner.non_durable.get();
        // A branch view's head (and live base) is kept current upstream,
        // over a frozen base too: only a snapshot is wholly this store's.
        let reach = client
            .then(|| sync::remote_reach(&opts, non_durable, read.cut.is_some()))
            .flatten();
        if reach.is_some() {
            self.remote_shape(&prepared.query)?;
        }
        let view = opts.read_view.source.clone();
        let attached = match reach {
            Some(reach) => {
                self.attach_remote(prepared, read.include_deleted, &view, reach)
                    .await
            }
            None => None,
        };
        // A live result reads as far as its own upstream read is settled.
        let read = match &attached {
            Some((key, _)) => ReadSpec {
                position: Position::Remote(key.clone()),
                ..read
            },
            None => read,
        };
        let remote = attached.map(|(_, signal)| signal);
        let settled = match (&remote, client) {
            (Some(signal), _) => sync::SettledBy::Remote(signal.clone()),
            (None, true) => sync::SettledBy::Never,
            (None, false) => sync::SettledBy::Always(self.inner.authority.get()),
        };
        let gate = match (&remote, self.link_hint()) {
            (Some(signal), Some(hint)) => {
                let deadline = sync::remote_deadline(
                    &opts,
                    non_durable,
                    sync::first_load_may_wait(hint.get()),
                );
                let live = sync::is_live(hint.get());
                if let Some(Some(at)) = deadline {
                    self.inner.wakes.wake_at(at);
                    self.inner.wakes.note_link(hint.get());
                }
                deadline.map(|deadline| sync::Gate {
                    signal: signal.clone(),
                    hint,
                    live,
                    deadline,
                    relay_view: non_durable && opts.tier != ReadTier::Remote,
                    wakes: Rc::clone(&self.inner.wakes),
                })
            }
            _ => None,
        };
        let include_deleted = read.include_deleted;
        let inner = self.inner.without_overlay();
        let backlog = fanout::Backlog::Reader(opts.backlog_rows);
        let (queue, group) = match inner
            .subscribe_member(prepared, identity, read, settled, backlog, dormant)
            .await
        {
            Ok(member) => member,
            Err(error) => {
                if let (Some(_), Some(reach)) = (&remote, reach) {
                    self.detach_remote(
                        &prepared.query,
                        &prepared.binding,
                        include_deleted,
                        &view,
                        reach,
                    );
                }
                return Err(error);
            }
        };
        Ok(SubscriptionStream {
            queue,
            dropped: inner.fan.borrow().dropped.clone(),
            gate,
            hold: None,
            group,
            refused: remote.clone(),
            remote: remote.zip(reach).map(|(_, reach)| {
                (
                    self.inner.clone(),
                    prepared.query.clone(),
                    prepared.binding.clone(),
                    include_deleted,
                    view,
                    reach,
                )
            }),
        })
    }

    /// A row's provenance as Jazz's row metadata spells it: created at, by
    /// (canonical author), updated at, by. `None` when the store has no
    /// such row. `table` is a schema or stored table name.
    pub async fn row_provenance(
        &self,
        table: &str,
        row: RowUuid,
    ) -> Result<Option<(u64, String, u64, String)>, Error> {
        let _operation = self.write_operation().await;
        let active_schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let schema = active_schema.clone();
        let Some(table) = schema.table(table).ok().or_else(|| schema.by_stored(table)) else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT \"$createdAt\", \"$createdBy\", COALESCE(\"$updatedAt\", \"$createdAt\"), \
             COALESCE(\"$updatedBy\", \"$createdBy\") FROM {} WHERE id = ?1 ORDER BY _branch LIMIT 1",
            quote(&table.stored)
        );
        let stamps: Option<(Option<i64>, Option<i64>, Option<i64>, Option<i64>)> = inner
            .conn
            .cached_row(&sql, [row.0.as_bytes().to_vec()], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .await
            .optional()
            .map_err(storage)?;
        let Some((created_at, Some(created_by), updated_at, Some(updated_by))) = stamps else {
            return Ok(None);
        };
        let canonical = async |code: i64| -> Result<String, Error> {
            let (account, issuer, subject) = inner.author_parts(code).await?;
            let accountless = account == jazz_types::account_registry::SYSTEM_ACCOUNT_ID.0
                && issuer != AuthorSubject::SYSTEM_ISSUER;
            Ok(if accountless {
                serde_json::to_string(&(issuer, subject))
            } else {
                serde_json::to_string(&(account.to_string(), issuer, subject))
            }
            .expect("author parts have a JSON spelling"))
        };
        Ok(Some((
            created_at.unwrap_or(0) as u64,
            canonical(created_by).await?,
            updated_at.unwrap_or(0) as u64,
            canonical(updated_by).await?,
        )))
    }

    /// How many distinct authors this database has interned.
    #[doc(hidden)]
    pub async fn interned_authors_for_test(&self) -> usize {
        let _operation = self.write_operation().await;
        self.inner
            .without_overlay()
            .conn
            .cached_row("SELECT COUNT(*) FROM _jazz_authors", [], |row| {
                row.get::<_, i64>(0)
            })
            .await
            .map_or(0, |count| count as usize)
    }

    pub fn runtime_stats_for_test(&self) -> RuntimeStats {
        let live = self.inner.fan.borrow().live_members();
        let shapes: BTreeSet<Shape> = live.iter().map(|(shape, _)| *shape).collect();
        RuntimeStats {
            active_subscriptions: live.len(),
            active_prepared_shapes: shapes.len(),
            active_shape_params: live.iter().filter(|(_, bound)| *bound).count(),
        }
    }

    /// Rows this store's live results hold, kept current as results change:
    /// a gauge any thread may read. Shared results count once.
    pub fn held_rows(&self) -> Arc<HeldRows> {
        self.inner.fan.borrow().held.clone()
    }

    pub fn fanout_stats(&self) -> fanout::FanoutStats {
        fanout::FanoutStats {
            coalesced: self.inner.coalesced.get(),
            ..self.inner.fanout_stats.borrow().clone()
        }
    }

    /// A one-shot read with array relations nested as a subscription nests
    /// them, as `identity` (`None`: unchecked): the full re-run a live
    /// result is compared with in tests.
    #[cfg(any(test, feature = "testing"))]
    pub async fn all_nested_for_test(
        &self,
        prepared: &PreparedQuery,
        opts: ReadOpts,
        identity: Option<AuthorSubject>,
    ) -> Result<Vec<CurrentRow>, Error> {
        let _operation = self.write_operation().await;
        let inner = self.inner.without_overlay();
        let read = ReadSpec::of(&opts, inner).await?;
        let rows = inner
            .run_for_reader(prepared, identity, &read, false)
            .await?;
        inner.nest_relations(prepared, identity, &read, rows).await
    }

    /// Deliver the rows written since the last dispatch to the groups they
    /// wake (keyed invalidation; see `fanout`).
    async fn notify(&self) {
        let inner = self.inner.without_overlay();
        let changes = std::mem::take(&mut *inner.changed.borrow_mut());
        if !inner.sessions.borrow().is_empty() {
            inner
                .since_tick
                .borrow_mut()
                .extend(changes.iter().cloned());
        }
        inner.dispatch(changes).await;
    }

    // ---- writes ---------------------------------------------------------

    /// A shard hold may be granted while this operation is queued or fetching
    /// chunks. Check under the lease on every attempt, and release it while
    /// waiting so the shard can land or release the part.
    async fn wait_for_rows<'a>(
        &'a self,
        mut operation: futures::lock::MutexGuard<'a, ()>,
        rows: &[[u8; 16]],
    ) -> Result<futures::lock::MutexGuard<'a, ()>, Error> {
        while !rows.is_empty() && self.inner.shard.borrow().holds_any(rows) {
            // An origin callback owns the outer lease until it returns.
            if self.origin.is_some() {
                self.inner.refuse_held(rows)?;
            }
            drop(operation);
            std::future::poll_fn(|cx| self.inner.shard.borrow_mut().wait_unheld(rows, cx)).await;
            operation = self.write_operation().await;
        }
        Ok(operation)
    }

    pub async fn insert(
        &self,
        table: &str,
        cells: BTreeMap<String, Value>,
        mut opts: InsertOptions,
    ) -> Result<WriteHandle, Error> {
        if opts.row_id.is_none() {
            opts.row_id = Some(self.inner.ids.borrow_mut().next_row_id());
        }
        let who = who(opts.identity.clone());
        let op = StagedOp::Insert(table.to_owned(), cells, opts);
        self.write_with_fetch(op, who).await
    }

    pub async fn update(
        &self,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        opts: UpdateOptions,
    ) -> Result<WriteHandle, Error> {
        let who = who(opts.identity.clone());
        let op = StagedOp::Update(table.to_owned(), row, cells, opts);
        self.write_with_fetch(op, who).await
    }

    pub async fn upsert(
        &self,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        opts: UpsertOptions,
    ) -> Result<WriteHandle, Error> {
        let who = who(opts.identity.clone());
        let op = StagedOp::Upsert(table.to_owned(), row, cells, BTreeMap::new(), opts);
        self.write_with_fetch(op, who).await
    }

    pub async fn delete(
        &self,
        table: &str,
        row: RowUuid,
        opts: DeleteOptions,
    ) -> Result<WriteHandle, Error> {
        let who = who(opts.identity.clone());
        let op = StagedOp::Delete(table.to_owned(), row, opts);
        self.write_with_fetch(op, who).await
    }

    pub async fn restore(
        &self,
        table: &str,
        row: RowUuid,
        content: Option<BTreeMap<String, Value>>,
        opts: RestoreOptions,
    ) -> Result<WriteHandle, Error> {
        let who = who(opts.identity.clone());
        let op = StagedOp::Restore(table.to_owned(), row, content, opts);
        self.write_with_fetch(op, who).await
    }

    async fn write_with_fetch(&self, op: StagedOp, who: Who) -> Result<WriteHandle, Error> {
        self.write_streamed_with_fetch(op, who, None).await
    }

    /// [`Db::write_with_fetch`] for a row whose stream and encrypted
    /// siblings may already have been sealed (`streamed`). With encryption
    /// hooks, each attempt seals the write as its caller named it, inside
    /// the write's own transaction, before anything chunks or stores it.
    async fn write_streamed_with_fetch(
        &self,
        op: StagedOp,
        who: Who,
        streamed: Option<large_ops::StreamedSeal<'_>>,
    ) -> Result<WriteHandle, Error> {
        let row = op.row().map(|row| *row.0.as_bytes());
        // Boxed: a sealed write's state stays off the caller's stack,
        // which a client thread keeps small.
        if self.inner.e2ee_hooks().is_some() {
            return Box::pin(self.fetching_with(row.as_slice(), op, async |op| {
                self.write_sealed(op, who.clone(), streamed).await
            }))
            .await;
        }
        let op = {
            let _operation = self.write_operation().await;
            self.prepare_write(op)?
        };
        // Boxed, as a sealed write is: a write's state is large, and every
        // caller's future (and `block_on`) would otherwise carry and move it.
        Box::pin(self.fetching_with(row.as_slice(), op, async |op| {
            self.write_prepared(op, who.clone()).await
        }))
        .await
    }

    /// One write. On a client, a local (unauthenticated) write is also an
    /// upload: it is recorded for the authority, which decides its fate.
    fn prepare_write(&self, op: StagedOp) -> Result<PreparedWrite, Error> {
        let schema = self.operation_schema();
        self.inner.as_ref().prepare_write(schema, op)
    }

    async fn write_prepared(&self, mut op: PreparedWrite, who: Who) -> Result<WriteHandle, Error> {
        let row = op.op.row();
        self.commit_prepared(
            row,
            std::slice::from_mut(&mut op),
            async |inner, seq, origin, ops| {
                inner.apply_authored(&mut ops[0], who, seq, origin).await
            },
        )
        .await
    }

    /// Commit the writes `apply` makes into `ops` (and records its upload).
    /// The caller owns `ops` and the commit only borrows them: a
    /// `PreparedWrite` is large, and moving it out through each scope the
    /// commit runs in costs every local write (jazz#6407 did, about 17% of
    /// `stage_plan_update_under_policy`).
    async fn commit_prepared<Ops: AsRef<[PreparedWrite]> + ?Sized>(
        &self,
        row: Option<RowUuid>,
        ops: &mut Ops,
        apply: impl AsyncFnOnce(
            &Store<Driver>,
            u64,
            Option<([u8; 16], u64)>,
            &mut Ops,
        ) -> Result<WriteHandle, Error>,
    ) -> Result<WriteHandle, Error> {
        self.inner.without_overlay().require_mutation_admission()?;
        if let Some(row) = row {
            self.inner.refuse_held(&[*row.0.as_bytes()])?;
        }
        self.with_upload(async || {
            let (prior, mark) = {
                let inner = self.inner.without_overlay();
                (inner.seq.get(), inner.changed.borrow().len())
            };
            let (notify, handle) = self.write_unnotified(&mut *ops, apply).await?;
            // A no-op handle names an existing version, so only record an
            // upload for a new commit. Its upload joins the transaction.
            if notify
                && let Err(error) = self
                    .record_upload(ops.as_ref(), handle.tx, sync::Kind::Mergeable, None)
                    .await
            {
                let inner = self.inner.without_overlay();
                inner.seq.set(prior);
                inner.changed.borrow_mut().truncate(mark);
                return Err(error);
            }
            if notify {
                self.notify().await;
            }
            Ok(handle)
        })
        .await
    }

    /// Seal a write and commit its internal companion rows before it, in
    /// the same transaction.
    ///
    /// The caller holds the write operation's lease ([`Db::write_operation`],
    /// taken by [`Db::fetching_with`] for every caller), as
    /// [`Db::prepare_write`]'s callers do: the schema it reads stays the one
    /// the write is sealed and applied under.
    async fn write_sealed(
        &self,
        mut op: StagedOp,
        who: Who,
        streamed: Option<large_ops::StreamedSeal<'_>>,
    ) -> Result<WriteHandle, Error> {
        debug_assert!(
            self.holds_write_operation(),
            "a sealed write runs under the write operation's lease"
        );
        let schema = self.operation_schema();
        let mut companions = Vec::new();
        let mut ops = Vec::new();
        let written = self
            .commit_prepared(op.row(), &mut ops, async |inner, seq, origin, ops| {
                let staged = inner.seal_op(&schema, &mut op, streamed).await?;
                companions = e2ee_write::companion_names(&staged);
                let member = match &op {
                    StagedOp::Insert(table, _, options) => {
                        inner.creator_member(&schema, table, options).await?
                    }
                    _ => None,
                };
                ops.reserve(staged.len() + 1);
                // Each apply clears its derived values and nodes. Save the
                // caller's edits while applying the companions.
                let given = (inner.derived.take(), inner.pending_nodes.take());
                for companion in staged {
                    let mut companion = inner.prepare_write(schema.clone(), companion)?;
                    inner
                        .apply_authored(&mut companion, who.clone(), seq, origin)
                        .await?;
                    ops.push(companion);
                }
                inner.derived.borrow_mut().extend(given.0);
                inner.pending_nodes.borrow_mut().extend(given.1);
                let mut op = inner.prepare_write(schema.clone(), op)?;
                let handle = inner
                    .apply_authored(&mut op, who.clone(), seq, origin)
                    .await?;
                ops.push(op);
                if let Some(member) = member {
                    let mut member = inner.creator_member_write(schema, member).await?;
                    inner
                        .apply_authored(&mut member, who.clone(), seq, origin)
                        .await?;
                    ops.push(member);
                }
                Ok(handle)
            })
            .await;
        if written.is_err()
            && !companions.is_empty()
            && let Some(hooks) = self.inner.e2ee_hooks()
        {
            hooks.companions_dropped(&companions);
        }
        written
    }

    /// On a replica, a local commit and its upload record are one SQLite
    /// transaction.
    async fn with_upload<R>(&self, f: impl AsyncFnOnce() -> Result<R, Error>) -> Result<R, Error> {
        let wrap = {
            let inner = self.inner.without_overlay();
            inner.client().is_some()
        };
        if !wrap {
            return f().await;
        }
        let conn = self.inner.without_overlay().conn.clone();
        conn.db_scope("upload_local", async || f().await).await
    }

    /// Run one write atomically. Returns whether it committed a change;
    /// the caller notifies subscribers once its upload record is in.
    async fn write_unnotified<Ops: ?Sized>(
        &self,
        ops: &mut Ops,
        apply: impl AsyncFnOnce(
            &Store<Driver>,
            u64,
            Option<([u8; 16], u64)>,
            &mut Ops,
        ) -> Result<WriteHandle, Error>,
    ) -> Result<(bool, WriteHandle), Error> {
        let standalone = {
            let inner = self.inner.without_overlay();
            let seq = inner.fresh_seq();
            let conn = inner.conn.clone();
            let mark = inner.changed.borrow().len();
            // A standalone commit takes the writer id a thin client's write
            // gave it (`Db::write_as_origin`), on every attempt of the write
            // (`Db::fetching_with` runs one again). Its seq is not used up
            // unless it commits, and the next commit takes it: what this one
            // put in `own_order` for it goes back, so no other commit
            // inherits its writer id, nor it another's (and `fresh_seq`
            // drops whatever an exit after this one leaves).
            let origin = self.origin.as_ref().and_then(|origin| origin.key.get());
            let prior = inner.own_order.borrow().get(&seq).copied();
            let restore = |inner: &Store<Driver>| match prior {
                Some(order) => {
                    inner.own_order.borrow_mut().insert(seq, order);
                }
                None => {
                    inner.own_order.borrow_mut().remove(&seq);
                }
            };
            inner.cover_commit_seq().await?;
            let applied = conn
                .db_scope("w", async || {
                    // Boxed: applying a write is a large future, and every
                    // scope above would otherwise carry and move its state.
                    inner.unit_deletes.borrow_mut().clear();
                    let handle = Box::pin(apply(inner, seq, origin, ops)).await?;
                    inner.prune_unit_deletes().await?;
                    // The authority records the fate of a commit made under a
                    // client's id in the commit itself.
                    {
                        let wrote = handle.seq == inner.own_pos(seq);
                        if let (true, true, Some((node, tx))) =
                            (wrote, inner.me.get() == sync::ACCEPTED, origin)
                        {
                            inner.record_fate(node, tx, &Ok(())).await?;
                            inner.record_settled(node, tx, Some(Pos::at(seq))).await?;
                            // Its entry ages out if all it wrote is latest-only,
                            // as the commit's version declares (SPEC 8 §8.14).
                            let prunable = {
                                let changed = inner.changed.borrow();
                                changed.len() > mark
                                    && changed[mark..].iter().all(|(stored, ..)| {
                                        inner
                                            .retention_of(inner.owner_version.get())
                                            .contains(stored)
                                    })
                            };
                            inner.note_origin_entry(node, tx, prunable).await?;
                        }
                        Ok((wrote, handle))
                    }
                })
                .await;
            match applied {
                Ok((wrote, handle)) => {
                    if !wrote {
                        restore(inner);
                    } else if let Some(origin) = &self.origin {
                        // The client's write is made: no later commit of the
                        // same call takes its id.
                        origin.key.set(None);
                    }
                    if wrote {
                        inner.seq.set(inner.seq.get().max(seq));
                    }
                    (wrote, handle)
                }
                Err(error) => {
                    inner.changed.borrow_mut().truncate(mark);
                    restore(inner);
                    return Err(error);
                }
            }
        };
        Ok(standalone)
    }

    // ---- schema evolution -------------------------------------------------

    /// Admit `schema`, with the migration lenses into it (lenses into other
    /// versions are ignored), as a deploy does. The stored tables grow to
    /// hold it: new tables, new columns (`ADD COLUMN ... DEFAULT`, no rows
    /// rewritten) and new indexes; a lens's added columns take its
    /// defaults, and a renamed table or column keeps the stored table or
    /// column of its source, so every version reads and writes the same
    /// rows (see [`crate::names`]). Changing a column's type in place is
    /// not supported yet, and a new required column needs a default.
    ///
    /// Admitting never makes `schema` current: sessions that declare it
    /// read and write by its names, and a store installs it as its own
    /// schema only when it opens under it (a running store never switches
    /// schema).
    pub async fn admit_schema_with_lenses(
        &self,
        schema: JazzSchema,
        lenses: &[MigrationLens],
    ) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.admit(schema, lenses).await?;
        self.inner.without_overlay().publish_schema();
        Ok(())
    }

    /// Admit the schema of another build of this app that shares this open
    /// store (a browser tab of an earlier or later deploy joining the
    /// worker that holds it), when the two builds differ only in their
    /// indexes. Afterwards the store's indexes are the union of both
    /// builds' (an index is never dropped), so a query the joining build
    /// plans on an index it declares finds it built, and sessions
    /// declaring either build's version are served.
    ///
    /// - The same version (a single-column index differs): the schema is
    ///   admitted as an index-only deploy admits it, building its indexes.
    /// - A sibling version (a composite index differs, which the version id
    ///   covers): admitted through `migrations`' lens from this store's
    ///   current version, which must be empty. Its rows are stored exactly
    ///   as the current version's.
    ///
    /// Refused (a schema error, nothing admitted) unless the two schemas are provably identical in storage: the same
    /// tables, columns, types, references, branch keys, merge strategies,
    /// history and policies, with only `indexed_columns` and
    /// `composite_indexes` differing. The current version stays the one the
    /// store opened with: this admits a version beside it, as a server
    /// keeps an older deployment live beside a newer one.
    pub async fn admit_sibling_build(
        &self,
        schema: JazzSchema,
        migrations: crate::options::Migrations,
    ) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        let (current, admitted) = {
            let inner = self.inner.without_overlay();
            (inner.owner().jazz.clone(), inner.admitted())
        };
        if !same_storage(&current, &schema) {
            return Err(schema_error(
                "another build shares this store only when its schema differs in indexes alone",
            ));
        }
        let version = schema.version_id();
        if let Some((_, known)) = admitted.iter().find(|(id, _)| *id == version) {
            // The store already keeps every index this build declares (the
            // same build again, or one with fewer): nothing to admit, and no
            // session is reset.
            if indexes_cover(known, &schema) {
                return Ok(());
            }
            self.admit(schema.clone(), &[]).await?;
            // Serve the version with the union of both builds' indexes, so
            // admitting either again is a no-op and a view of either fits.
            let joined = known.with_single_column_indexes_of(&schema);
            let inner = self.inner.without_overlay();
            if let Some((_, entry)) = Rc::make_mut(&mut *inner.admitted.borrow_mut())
                .iter_mut()
                .find(|(id, _)| *id == version)
            {
                *entry = joined;
            }
        } else {
            let from = current.version_id();
            let lens = migrations
                .lenses
                .iter()
                .find(|lens| lens.source == from && lens.target == version)
                .cloned()
                .ok_or_else(|| {
                    schema_error("another build's version has no lens from this store's version")
                })?;
            if lens
                .table_lenses
                .iter()
                .any(|table| table.source_table != table.target_table || !table.ops.is_empty())
            {
                return Err(schema_error(
                    "another build shares this store only through an empty lens",
                ));
            }
            self.add_migrations(migrations);
            self.admit(schema, std::slice::from_ref(&lens)).await?;
        }
        self.inner.without_overlay().publish_schema();
        Ok(())
    }

    /// Apply `change` to the store's catalogue in one transaction: publish
    /// its rows, then admit its versions in order. A change that fails anywhere leaves the file and
    /// this database as they were.
    pub async fn apply_catalogue(
        &self,
        change: crate::catalogue::CatalogueChange,
    ) -> Result<(), Error> {
        self.apply_catalogue_checked(change, &[], async |_| Ok(()))
            .await
    }

    /// Apply a catalogue change and run a host's check after admission
    /// assigns stored names. Then keep the new host values in the same
    /// transaction. A failed check or conflicting host value rolls the whole
    /// change back. The check runs inside this call's operation, on a handle
    /// of its own.
    pub async fn apply_catalogue_checked(
        &self,
        change: crate::catalogue::CatalogueChange,
        kept: &[(crate::host::HostTable, Vec<u8>, Vec<u8>)],
        check: impl AsyncFnOnce(&Db<Driver>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.apply_catalogue_now(change, kept, check).await
    }

    /// A handle on this store for a callback that runs while this handle's
    /// operation holds the store: its own calls serialize with each other,
    /// not with the operation that runs it.
    fn under_operation(&self) -> Db<Driver> {
        Db {
            inner: self.inner.clone(),
            view: self.view.clone(),
            defer_fetches: self.defer_fetches,
            origin: Some(OriginWriteContext {
                key: Cell::new(None),
                operation: futures::lock::Mutex::new(()),
            }),
        }
    }

    async fn apply_catalogue_now(
        &self,
        change: crate::catalogue::CatalogueChange,
        kept: &[(crate::host::HostTable, Vec<u8>, Vec<u8>)],
        check: impl AsyncFnOnce(&Db<Driver>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let versions_changed = !change.admit.is_empty();
        let saved = {
            let inner = self.inner.without_overlay();
            (
                inner.physical(),
                inner.names(),
                inner.admitted(),
                inner.owner(),
                inner.owner_version.get(),
            )
        };
        let conn = self.inner.without_overlay().conn.clone();
        let result = conn
            .db_scope("jazz_catalogue", async || {
                crate::catalogue::put(&conn, &change.put).await?;
                for (schema, lenses) in change.admit {
                    self.admit(schema, &lenses).await?;
                }
                check(&self.under_operation()).await?;
                for (table, key, value) in kept {
                    if let Some(existing) =
                        crate::host::put_if_absent(&conn, *table, key, value).await?
                        && existing != *value
                    {
                        return Err(Error::new(
                            ErrorCode::Schema,
                            "this change keeps a value that conflicts with the one kept before",
                        ));
                    }
                }
                // A permissions revision or bundle may bring a creator
                // policy without a new version: the ticks build its index.
                let inner = self.inner.without_overlay();
                inner.creator_stale.set(true);
                inner.creator_armed.set(true);
                Ok(())
            })
            .await;
        if result.is_err() {
            let inner = self.inner.without_overlay();
            let (physical, names, admitted, owner, owner_version) = saved;
            inner.physical.replace(physical);
            names.publish_null_defaults();
            inner.retention_by_version.borrow_mut().clear();
            inner.names.replace(names);
            inner.admitted.replace(admitted);
            inner.owner.replace(owner);
            inner.owner_version.set(owner_version);
            inner.reset_everything().await;
        } else if versions_changed {
            self.inner.without_overlay().publish_schema();
        }
        result
    }

    /// Publish the bundle that selects `schema`'s structure as the write
    /// schema, with `schema`'s policies, and return its id (see
    /// [`crate::catalogue::bundle_id`]). Nothing is activated: sessions
    /// pinned to it are governed by it. Publishing it again changes nothing.
    pub async fn publish_bundle(
        &self,
        schema: &jazz_model::model::public_schema::Schema,
    ) -> Result<crate::catalogue::BundleId, Error> {
        let hash = crate::catalogue::structural_hash(schema);
        let permissions = crate::catalogue::permissions_of(schema);
        let id = crate::catalogue::bundle_id(&hash, &permissions)?;
        let published_at = crate::catalogue::now_millis();
        self.apply_catalogue(crate::catalogue::CatalogueChange {
            put: crate::catalogue::CataloguePut {
                bundles: vec![(hash, permissions, published_at)],
                ..Default::default()
            },
            ..Default::default()
        })
        .await?;
        Ok(id)
    }

    /// The current schema, with its policies.
    pub fn current_schema(&self) -> JazzSchema {
        self.inner.published_schema.borrow().jazz.clone()
    }

    /// The store's catalogue: every schema, lens and permissions revision
    /// it keeps (see [`crate::catalogue`]).
    pub async fn catalogue(&self) -> Result<crate::catalogue::CatalogueRows, Error> {
        let _operation = self.write_operation().await;
        crate::catalogue::read(&self.inner.without_overlay().conn).await
    }

    /// The direct targets of this schema's published forward migrations.
    pub async fn catalogue_successors(
        &self,
        hash: &jazz_model::model::public_schema::SchemaHash,
    ) -> Result<HashSet<jazz_model::model::public_schema::SchemaHash>, Error> {
        let _operation = self.write_operation().await;
        crate::catalogue::successors(&self.inner.without_overlay().conn, hash).await
    }

    /// The schemas reachable from this hash through published forward migrations.
    pub async fn catalogue_descendants(
        &self,
        hash: &jazz_model::model::public_schema::SchemaHash,
    ) -> Result<HashSet<jazz_model::model::public_schema::SchemaHash>, Error> {
        let _operation = self.write_operation().await;
        crate::catalogue::descendants(&self.inner.without_overlay().conn, hash).await
    }

    /// A published schema and the identities of its tables and columns,
    /// read together from the current catalogue transaction.
    pub async fn catalogue_schema_and_stored_names(
        &self,
        hash: &jazz_model::model::public_schema::SchemaHash,
    ) -> Result<
        (
            jazz_model::model::public_schema::Schema,
            crate::values::StoredNames,
        ),
        Error,
    > {
        let _operation = self.write_operation().await;
        let conn = &self.inner.without_overlay().conn;
        let schema = crate::catalogue::schema(conn, hash)
            .await?
            .ok_or_else(|| schema_error(format!("schema {hash} is missing from the catalogue")))?;
        let version = JazzSchema::new(&schema)
            .map_err(|error| schema_error(error.to_string()))?
            .version_id();
        // Read the transaction's catalogue: another instance can have
        // admitted this version since the runtime loaded its own names.
        let mut statement = conn
            .prepare(
                "SELECT tbl, col, stored_tbl, stored_col FROM _jazz_names \
             WHERE n = (SELECT n FROM _jazz_versions WHERE version = ?1)",
                true,
            )
            .map_err(storage)?;
        let rows: Vec<(String, String, String, String)> = statement
            .query_map([version.as_bytes().as_slice()], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .await
            .map_err(storage)?
            .collect()
            .await
            .map_err(storage)?;
        let mut names = crate::values::StoredNames::default();
        for (table, column, stored_table, stored_column) in rows {
            let (_, columns) = names
                .tables
                .entry(table)
                .or_insert_with(|| (stored_table, BTreeMap::new()));
            if !column.is_empty() {
                columns.insert(column, stored_column);
            }
        }
        Ok((schema, names))
    }

    /// Admit `schema` with the lenses into it.
    async fn admit(&self, schema: JazzSchema, lenses: &[MigrationLens]) -> Result<(), Error> {
        {
            let inner = self.inner.without_overlay();
            let version = schema.version_id();
            let mut defaults = BTreeMap::new();
            let mut copies = BTreeMap::new();
            for lens in lenses.iter().filter(|lens| lens.target == version) {
                let effects = LensEffects::of(lens)?;
                defaults.extend(effects.defaults);
                copies.extend(effects.copies);
            }
            let base = inner.owner().names();
            let mut names = inner.names();
            let mut target = names.resolve(&schema, lenses, Some(&base))?;
            let cells = inner.lens_cells(&target, lenses)?;
            let nulls = inner.lens_null_defaults(&target, lenses)?;
            Rc::make_mut(&mut names).add_null_defaults(&nulls)?;
            let earlier_types = inner.admitted_types();
            // Before a lens's defaults fill in: a branch column's default
            // is the schema's own, so a replica that never saw the lens
            // keys rows the same way.
            names.check_branches(&target)?;
            names.check_types(&target)?;
            for table in target.tables.values_mut() {
                let physical_schema = inner.physical();
                let stored = physical_schema.tables.get(&table.stored);
                for column in &mut table.columns {
                    let earlier = earlier_types.get(&(table.stored.clone(), column.stored.clone()));
                    // `check_types` holds a column that a
                    // migration made required to its stored type.
                    let changes = names
                        .null_defaults()
                        .has_column(&table.stored, &column.stored);
                    if !changes && earlier.is_some_and(|earlier| *earlier != column.ty) {
                        return Err(unsupported(format!(
                            "changing the type of {}.{}",
                            table.name, column.name
                        )));
                    }
                    if stored.is_some_and(|stored| stored.column(&column.stored).is_some()) {
                        continue;
                    }
                    if let Some(default) = defaults.get(&(table.name.clone(), column.name.clone()))
                    {
                        // Rows are keyed by the schema's own default (see
                        // `check_branches` above), so a lens may not key
                        // them by another one.
                        if table.branch_by.contains(&column.name)
                            && column.default.as_ref() != Some(default)
                        {
                            return Err(unsupported(format!(
                                "a lens default for branch column {}.{} other than its declared default",
                                table.name, column.name
                            )));
                        }
                        column.default = Some(default.clone());
                    }
                    // A copy is filled from its source.
                    let copy = copies.contains_key(&(table.name.clone(), column.name.clone()));
                    if stored.is_some() && column.default.is_none() && !column.nullable() && !copy {
                        return Err(unsupported(format!(
                            "adding required column {}.{} without a default",
                            table.name, column.name
                        )));
                    }
                }
            }
            inner.write_admission(&target, cells, nulls, false).await?;
            if !inner
                .admitted()
                .iter()
                .any(|(admitted, _)| *admitted == version)
            {
                Rc::make_mut(&mut *inner.admitted.borrow_mut()).push((version, schema));
                inner.note_admitted_types(version, &target);
            }
            // Admitting writes the file: the ticks build an index the
            // version's policies call for.
            inner.creator_stale.set(true);
            inner.creator_armed.set(true);
        }
        let inner = self.inner.without_overlay();
        inner.reset_everything().await;
        // Clients store rows by these names: they learn the new version
        // before its rows.
        for session in &mut *inner.sessions.borrow_mut() {
            session.owe_catalogue();
        }
        Ok(())
    }
}

/// Why a replica refuses an upstream whose authority namespace is not the
/// one it mirrors (INV-SYNC-54). Nothing on the wire tells a recreated server
/// store from another app's, so the message names both, and the one way on.
/// A store keeps `version` under other names than its authority, which never
/// confirmed them: it was opened without the app's migrations.
fn store_opened_without_migrations(version: &crate::ids::SchemaVersionId) -> Error {
    Error::new(
        ErrorCode::StoreOpenedWithoutMigrations,
        format!(
            "this store keeps schema version {} under other names than the server, which never confirmed them: it was opened without the app's migrations, so it took this version as the app's first. That happens when the app ships no migration into this version: `defineApp(schema, {{ migrations: \"none\" }})`, a migrations/index.ts that misses it (run `npx jazz-tools validate`), or React Native before alpha.61. Ship the app's migrations (see https://jazz.tools/docs/schemas/migrations), then rebuild this store, or reset it with deleteClientStorage(), which drops its unsynced writes",
            uuid::Uuid::from_bytes(*version.as_bytes())
        ),
    )
}

fn authority_changed() -> Error {
    Error::new(
        ErrorCode::AuthorityChanged,
        "the server's authority changed: its catalogue keeps a different authority namespace \
         than this store, so its store was recreated (a deleted data directory, a restarted \
         in-memory server, a new environment behind the same URL) or it is another app's. \
         This store's rows and unsynced writes belong to the old history and do not sync with \
         it; reset the local store (`db.deleteClientStorage()` in jazz-tools, or open a fresh \
         store) and reconnect, or point the client back at the old server",
    )
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Admit an upstream's versions under the names it stores them by
    /// (see `SyncMessage::Catalogue`), so this replica stores rows as it
    /// does. Stored names are derived alike on every store (SPEC 10.7), so
    /// a version this store admitted has the upstream's names already; one
    /// it names otherwise (admitted without the app's lenses) is not
    /// supported yet, and nothing is renamed.
    ///
    /// It then keeps the authority's `namespace` (refusing an upstream of
    /// another app) and the versions the authority `confirmed`. Returns
    /// whether it took any version.
    async fn mirror_catalogue(
        &self,
        namespace: Option<[u8; 16]>,
        versions: Vec<sync::CatalogueVersion>,
        cells: Vec<sync::CatalogueCell>,
        defaults: Vec<sync::CatalogueDefault>,
        confirmed: &[([u8; 16], [u8; 16])],
    ) -> Result<bool, Error> {
        let known = self.namespace().await?;
        if let (Some(known), Some(namespace)) = (known, namespace)
            && known != namespace
        {
            return Err(authority_changed());
        }
        // A version this build cannot read is skipped, with its lens
        // cells; the versions it knows are taken as usual.
        let (versions, cells) = self.skip_unsupported_versions(versions, cells);
        let mirrored = !versions.is_empty();
        if mirrored {
            self.mirror_versions(versions, cells, defaults).await?;
        } else {
            // The versions have the names this store knows, and their
            // defaults must be the ones it reads by.
            for cell in &cells {
                if let Some(null) = cell.as_null_default()? {
                    self.names().null_defaults().check(&null)?;
                }
            }
        }
        let learned = known.is_none() && namespace.is_some();
        if let (true, Some(namespace)) = (learned, namespace) {
            self.persist_namespace(namespace).await?;
        }
        let conn = &self.conn;
        let mut names = self.names();
        let told = Rc::make_mut(&mut names).confirm(conn, confirmed).await? || learned;
        self.names.replace(names);
        // This store's own sessions (a worker's tabs) are told what it now
        // knows of the authority's catalogue.
        if told && !mirrored {
            for session in &mut *self.sessions.borrow_mut() {
                session.owe_catalogue();
            }
        }
        Ok(mirrored)
    }

    /// `versions` without the ones this build cannot read (recorded in
    /// `unsupported_versions`), and `cells` without those versions' cells.
    fn skip_unsupported_versions(
        &self,
        versions: Vec<sync::CatalogueVersion>,
        cells: Vec<sync::CatalogueCell>,
    ) -> (Vec<sync::CatalogueVersion>, Vec<sync::CatalogueCell>) {
        let mut skipped = BTreeSet::new();
        let versions = versions
            .into_iter()
            .filter(|version| match &version.schema {
                sync::CatalogueSchema::Known(_) => true,
                sync::CatalogueSchema::Unsupported { id, error, .. } => {
                    tracing::warn!(
                        version = %id.0,
                        "skipping a catalogue schema version this build cannot read: {error}"
                    );
                    self.unsupported_versions
                        .borrow_mut()
                        .insert(*id, error.clone());
                    skipped.insert(*id.0.as_bytes());
                    false
                }
            })
            .collect();
        let cells = cells
            .into_iter()
            .filter(|cell| !skipped.contains(&cell.since))
            .collect();
        (versions, cells)
    }

    /// Take the upstream's versions, names and lens cells: whole or not at
    /// all, in the file and in memory. A catalogue this store cannot take
    /// (a stored column it keeps with another type) leaves it unchanged.
    async fn mirror_versions(
        &self,
        versions: Vec<sync::CatalogueVersion>,
        cells: Vec<sync::CatalogueCell>,
        defaults: Vec<sync::CatalogueDefault>,
    ) -> Result<(), Error> {
        let (physical, names, admitted) = (self.physical(), self.names(), self.admitted());
        let tags = self.names().tags().snapshot();
        let conn = self.conn.clone();
        let mirrored = conn
            .db_scope("jazz_mirror", async || {
                self.mirror_versions_steps(versions, cells, defaults).await
            })
            .await;
        if let Err(error) = mirrored {
            self.retention_by_version.borrow_mut().clear();
            self.physical.replace(physical);
            names.publish_null_defaults();
            self.names.replace(names);
            self.admitted.replace(admitted);
            self.names().tags().restore(tags);
            return Err(error);
        }
        let owner = Rc::new(self.named(&self.owner().jazz));
        self.owner.replace(owner.clone());
        // No creator index work: a mirrored version is structural (sync
        // carries no policies or permissions), so it brings no creator
        // check. This store's creator checks come from its own schema (an
        // open) and from deploys applied to it (`apply_catalogue`), which
        // mark the work.
        self.reset_everything().await;
        // This store's own sessions (a worker's tabs) are sent the versions
        // it just took.
        for session in &mut *self.sessions.borrow_mut() {
            session.owe_catalogue();
        }
        Ok(())
    }

    /// Give each column of mirrored `target` this store does not store yet
    /// the default its upstream added it with: a lens's default for a
    /// column it adds is in no schema, and rows written before the column
    /// read it (as on the authority) only if the `ADD COLUMN` gives it.
    /// A default that does not fit the column is left out (the column then
    /// reads as before) rather than refusing the whole catalogue: it only
    /// changes how rows written before the column read.
    fn add_with_upstream_defaults(
        &self,
        target: &mut Schema,
        defaults: &BTreeMap<(&str, &str), &Value>,
    ) {
        if defaults.is_empty() {
            return;
        }
        for table in target.tables.values_mut() {
            let physical_schema = self.physical();
            let stored = physical_schema.tables.get(&table.stored);
            for column in &mut table.columns {
                // The upstream's default wins over the schema's own, as the
                // lens's does on the authority (see `admit`).
                if stored.is_some_and(|stored| stored.column(&column.stored).is_some()) {
                    continue;
                }
                let Some(value) = defaults.get(&(table.stored.as_str(), column.stored.as_str()))
                else {
                    continue;
                };
                if default_fits(column, value) {
                    column.default = Some((*value).clone());
                }
            }
        }
    }

    /// The defaults the columns of `versions` were added with in this
    /// store, read from the stored tables' DDL, which is what rows written
    /// before a column read (see [`sync::CatalogueDefault`]). An enum
    /// default goes by its variant's name: tags are this store's own.
    async fn added_defaults<'a>(
        &self,
        versions: impl IntoIterator<Item = (&'a JazzSchema, &'a crate::values::StoredNames)>,
    ) -> Result<Vec<sync::CatalogueDefault>, Error> {
        let mut found = BTreeMap::new();
        let mut ddl: HashMap<String, BTreeMap<String, String>> = HashMap::new();
        for (jazz, names) in versions {
            let schema = Schema::stored_as(jazz, names, self.names().tags());
            for table in schema.tables.values() {
                if !ddl.contains_key(&table.stored) {
                    let defaults = ddl_defaults(&self.conn, &table.stored).await?;
                    ddl.insert(table.stored.clone(), defaults);
                }
                let by_name: BTreeMap<String, String> = self
                    .names()
                    .enum_defaults(&table.stored)
                    .into_iter()
                    .collect();
                for column in &table.columns {
                    let key = (table.stored.clone(), column.stored.clone());
                    if found.contains_key(&key) {
                        continue;
                    }
                    let Some(literal) = ddl[&table.stored].get(&column.stored) else {
                        continue;
                    };
                    let value = match by_name.get(&column.stored) {
                        Some(name) => {
                            let name = Value::String(name.clone());
                            Some(match column.nullable() {
                                true => Value::Nullable(Some(Box::new(name))),
                                false => name,
                            })
                        }
                        None => {
                            // A default this store cannot read is left out
                            // (see `add_with_upstream_defaults`), not a
                            // reason to send no catalogue.
                            let Ok(cell) = ddl_literal(&self.conn, literal).await else {
                                continue;
                            };
                            if matches!(cell, Sql::Null) {
                                continue;
                            }
                            crate::values::column_from_sql(column, cell.as_ref(), &self.chunks)
                                .await
                                .ok()
                                .flatten()
                        }
                    };
                    if let Some(value) = value {
                        found.insert(key, value);
                    }
                }
            }
        }
        Ok(found
            .into_iter()
            .map(|((table, column), default)| sync::CatalogueDefault {
                table,
                column,
                default,
            })
            .collect())
    }

    async fn mirror_versions_steps(
        &self,
        versions: Vec<sync::CatalogueVersion>,
        cells: Vec<sync::CatalogueCell>,
        defaults: Vec<sync::CatalogueDefault>,
    ) -> Result<(), Error> {
        use crate::names::LensCell;
        let defaults: BTreeMap<(&str, &str), &Value> = defaults
            .iter()
            .map(|d| ((d.table.as_str(), d.column.as_str()), &d.default))
            .collect();
        // What versions read nulls as comes first: it says which versions may
        // share a stored column though they disagree on its optionality.
        let mut nulls = Vec::new();
        let mut lens_cells = Vec::with_capacity(cells.len());
        for cell in cells {
            match cell.as_null_default()? {
                Some(null)
                    if self
                        .names()
                        .null_defaults()
                        .of(&null.since, &null.table, &null.column)
                        != Some(&null.default) =>
                {
                    nulls.push(null)
                }
                Some(_) => {}
                None => lens_cells.push(cell),
            }
        }
        self.take_null_defaults(&nulls).await?;
        let cells = lens_cells;
        let cells: Vec<LensCell> = cells
            .into_iter()
            .map(LensCell::try_from)
            .collect::<Result<_, Error>>()?;
        let entries: Vec<(
            crate::ids::SchemaVersionId,
            crate::values::StoredNames,
            JazzSchema,
        )> = versions
            .into_iter()
            .map(|entry| {
                let names = crate::values::StoredNames {
                    tables: entry
                        .names
                        .into_iter()
                        .map(|(table, stored, columns)| {
                            (table, (stored, columns.into_iter().collect()))
                        })
                        .collect(),
                };
                let sync::CatalogueSchema::Known(version) = entry.schema else {
                    unreachable!("unsupported versions are skipped first")
                };
                (version.id, names, version.schema)
            })
            .collect();
        let mut fresh = std::collections::HashSet::new();
        for (version, names, _) in &entries {
            match self.names().get(version) {
                Some(local) if local == names => {}
                // No authority ever confirmed this version's names here: the
                // store minted them itself, opened without the lenses that
                // lead to it (a client that dropped the app's migrations).
                Some(_) if !self.names().confirmed(version) => {
                    return Err(store_opened_without_migrations(version));
                }
                Some(_) => {
                    return Err(crate::values::query_error(format!(
                        "this store keeps schema version {} under other names than its upstream: \
                         the two took different histories into it, so the app's migrations \
                         differ between them (one was opened without them, or with a \
                         migrations/index.ts from another branch). Ship the same migrations \
                         everywhere (`npx jazz-tools validate` regenerates migrations/index.ts; \
                         see https://jazz.tools/docs/schemas/migrations), then reset this store",
                        uuid::Uuid::from_bytes(*version.as_bytes())
                    )));
                }
                // Skipped: the app's history names it otherwise.
                None if self.names().skipped(version).is_some() => {
                    return Err(store_opened_without_migrations(version));
                }
                None => {
                    fresh.insert(*version);
                }
            }
        }
        for (version, names, schema) in entries {
            let jazz = if version == self.owner_version.get() {
                self.owner().jazz.clone()
            } else {
                schema
            };
            let mut target = Schema::stored_as(&jazz, &names, self.names().tags());
            self.add_with_upstream_defaults(&mut target, &defaults);
            // A copy is filled once, when its version is first admitted.
            let fills = if fresh.contains(&version) {
                cells
                    .iter()
                    .filter(|cell| cell.since == version)
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            // The authority stores a column under a name this store keeps
            // with another type (each re-added it while apart): its values
            // are never read as this store's.
            self.names().check_types(&target)?;
            self.write_admission(
                &target,
                fills,
                Vec::new(),
                version == self.owner_version.get(),
            )
            .await?;
            if !self.admitted().iter().any(|(id, _)| *id == version) {
                Rc::make_mut(&mut *self.admitted.borrow_mut()).push((version, jazz));
            }
        }
        let conn = &self.conn;
        if cells.is_empty() {
            return Ok(());
        }
        let mut names = self.names();
        Rc::make_mut(&mut names)
            .record_lens_cells(conn, cells)
            .await?;
        self.names.replace(names);
        Ok(())
    }

    /// An upstream image as this store keeps it: `None` for a table it
    /// does not store, without columns it does not (an upstream's that no
    /// version this replica knows names).
    fn stored_image(&self, mut image: sync::Image) -> Option<sync::Image> {
        let physical_schema = self.physical();
        let table = physical_schema.by_stored(&image.table)?;
        image
            .cells
            .retain(|(name, _)| name.starts_with('$') || table.by_stored(name).is_some());
        Some(image)
    }

    /// Extend [`Self::admitted_types`]'s cache with `version`, just
    /// admitted (the last of `admitted`) and named as `named`, so the next
    /// admission need not name it again. Nothing when the cache is not
    /// up to the version before it: the next call catches up as usual.
    fn note_admitted_types(&self, version: crate::ids::SchemaVersionId, named: &Schema) {
        let admitted = self.admitted();
        let mut cache = self.admitted_types.borrow_mut();
        let AdmittedTypes { versions, types } = &mut *cache;
        if self.names().get(&version).is_none()
            || versions.len() + 1 != admitted.len()
            || admitted.last().map(|(last, _)| *last) != Some(version)
            || versions
                .iter()
                .zip(admitted.iter())
                .any(|(kept, (admitted, _))| kept != admitted)
        {
            return;
        }
        #[cfg(debug_assertions)]
        {
            let columns = |schema: &Schema| -> BTreeMap<(String, String), ValueType> {
                schema
                    .tables
                    .values()
                    .flat_map(|table| {
                        table.columns.iter().map(|column| {
                            (
                                (table.stored.clone(), column.stored.clone()),
                                column.ty.clone(),
                            )
                        })
                    })
                    .collect()
            };
            let (_, schema) = admitted.last().expect("checked above");
            debug_assert_eq!(columns(named), columns(&self.named(schema)));
        }
        let types = Rc::make_mut(types);
        for table in named.tables.values() {
            for column in &table.columns {
                types
                    .entry((table.stored.clone(), column.stored.clone()))
                    .or_insert_with(|| column.ty.clone());
            }
        }
        versions.push(version);
    }

    /// Write an admitted version's stored tables and columns, its lens
    /// copies, names, lens cells and enum tags: whole or not at all, in the
    /// file and in memory. A `current` target (the schema made current)
    /// has its enum columns' tags put in its declaration order.
    /// Each stored column's type in the first admitted version (in
    /// `admitted` order) that stores it, keyed by stored table and column.
    /// Admitting a version checks it keeps those types. Kept across
    /// admissions and extended by the versions admitted since: naming every
    /// admitted version again for each one admitted grew with the square of
    /// the app's migrations. Only versions with recorded names are kept,
    /// since an admitted version's names never change once recorded; the
    /// cache restarts when `admitted` no longer begins with what it holds.
    fn admitted_types(&self) -> Rc<HashMap<(String, String), ValueType>> {
        let admitted = self.admitted();
        let mut cache = self.admitted_types.borrow_mut();
        let AdmittedTypes { versions, types } = &mut *cache;
        if versions.len() > admitted.len()
            || versions
                .iter()
                .zip(admitted.iter())
                .any(|(kept, (version, _))| kept != version)
        {
            *cache = AdmittedTypes::default();
            drop(cache);
            return self.admitted_types();
        }
        let fold = |types: &mut HashMap<(String, String), ValueType>, schema: &JazzSchema| {
            for table in self.named(schema).tables.into_values() {
                for column in table.columns {
                    types
                        .entry((table.stored.clone(), column.stored))
                        .or_insert(column.ty);
                }
            }
        };
        let mut rest = admitted[versions.len()..].iter();
        for (version, schema) in rest.by_ref() {
            if self.names().get(version).is_none() {
                // Unnamed yet: folded into this answer only.
                let mut answer = (**types).clone();
                fold(&mut answer, schema);
                for (_, schema) in rest {
                    fold(&mut answer, schema);
                }
                return Rc::new(answer);
            }
            fold(Rc::make_mut(types), schema);
            versions.push(*version);
        }
        types.clone()
    }

    /// Create the tables of a store that had none when it opened, every
    /// admitted version's columns at once (see
    /// [`crate::values::DeferredDdl`]), and give them the commit seq
    /// triggers, as admitting each version would have. Nothing when no DDL
    /// is deferred.
    async fn create_deferred_tables(&self) -> Result<(), Error> {
        let Some(deferred) = self.deferred_ddl.borrow_mut().take() else {
            return Ok(());
        };
        #[cfg(any(test, feature = "testing"))]
        crate::values::note_deferred_tables(self.conn.key(), None);
        execute_script(&self.conn, &deferred.script()).await?;
        self.cover_commit_seq_now().await
    }

    async fn write_admission(
        &self,
        target: &Schema,
        cells: Vec<crate::names::LensCell>,
        nulls: Vec<crate::null_defaults::NullDefault>,
        current: bool,
    ) -> Result<(), Error> {
        // A store whose table DDL is deferred is being installed by its
        // open, which fails as a whole if an admission does: nothing is
        // kept to restore. Keeping it cost a copy of the store's physical
        // schema and deferred DDL at every version of the app's lineage.
        if self.deferred_ddl.borrow().is_some() {
            let conn = self.conn.clone();
            return conn
                .db_scope("jazz_admit", async || {
                    self.write_admission_steps(target, cells, nulls, current)
                        .await
                })
                .await;
        }
        let (physical, names) = (self.physical(), self.names());
        let deferred = self.deferred_ddl.borrow().clone();
        let tags = self.names().tags().snapshot();
        let conn = self.conn.clone();
        let written = conn
            .db_scope("jazz_admit", async || {
                self.write_admission_steps(target, cells, nulls, current)
                    .await
            })
            .await;
        if written.is_err() {
            self.physical.replace(physical);
            #[cfg(any(test, feature = "testing"))]
            crate::values::note_deferred_tables(self.conn.key(), deferred.as_ref());
            self.deferred_ddl.replace(deferred);
            names.publish_null_defaults();
            self.names.replace(names);
            self.names().tags().restore(tags);
        }
        written
    }

    /// Give every table the commit seq row does not cover yet its
    /// triggers, and raise the row past what they hold (see
    /// `commit_seq`), in a scope of its own. The scopes of the store's own
    /// writes (`w`, `commit_batch`) and of the authority's accepted
    /// uploads call this first; it does nothing once the store is covered.
    /// Neither an open nor a replica's sync tick calls it: a store that is
    /// opened, read and ticked but never written keeps its file. Missing a
    /// write path only costs a scan at the next open, never a wrong seq:
    /// an uncovered table is always scanned. Calling it also lets later
    /// ticks build the creator indexes the store lacks
    /// ([`Store::build_next_creator_index`]); the write itself builds none.
    async fn cover_commit_seq(&self) -> Result<(), Error> {
        self.creator_armed.set(true);
        if !self.seq_uncovered.get() {
            return Ok(());
        }
        let conn = self.conn.clone();
        conn.db_scope("jazz_seq_cover", async || self.cover_commit_seq_now().await)
            .await
    }

    /// [`Store::cover_commit_seq`] inside the caller's write transaction.
    /// It scans again rather than trust the open's scan: what was written
    /// since is covered too. The in-memory seq is left alone: it already
    /// counts every seq this store handed out, and a replica's counter is
    /// its own (`load_client`).
    async fn cover_commit_seq_now(&self) -> Result<(), Error> {
        let recovered = crate::commit_seq::recover(
            &self.conn,
            self.physical().tables.keys(),
            crate::commit_seq::Cover::Write,
            None,
        )
        .await?;
        #[cfg(any(test, feature = "testing"))]
        self.seq_scans.borrow_mut().extend(recovered.scanned);
        #[cfg(not(any(test, feature = "testing")))]
        let _ = recovered;
        // A crash after covering wrote, before its scope commits.
        #[cfg(any(test, feature = "testing"))]
        if self.abort_in_seq_cover.get() {
            std::process::abort();
        }
        // A scope that rolls back takes the triggers with it; the next
        // open finds those tables uncovered and scans them again.
        self.seq_uncovered.set(false);
        Ok(())
    }

    /// Recompute which creator-code indexes the store lacks: a table gets
    /// one when a policy checked on its rows compares the creator's account
    /// (see [`crate::values::creator_checked`]), whether the policy comes
    /// from the current schema, an admitted version, a permissions revision
    /// or a published bundle. Only reads the file. A permissions revision or
    /// bundle this build cannot decode is skipped: its tables keep scanning.
    async fn refresh_creator_indexes(&self) -> Result<(), Error> {
        #[cfg(any(test, feature = "testing"))]
        if FAIL_CREATOR_REFRESHES.with(|cell| {
            let left = cell.get();
            cell.set(left.saturating_sub(1));
            left > 0
        }) {
            return Err(Error::new(
                ErrorCode::Storage,
                "creator index refresh failed (test)",
            ));
        }
        let mut schemas = vec![(*self.owner()).clone()];
        schemas.extend(
            self.admitted()
                .iter()
                .map(|(_, admitted)| self.named(admitted)),
        );
        let mut wanted = BTreeSet::new();
        for schema in &schemas {
            wanted.extend(crate::values::creator_checked(
                schema
                    .tables
                    .values()
                    .map(|table| (table.name.as_str(), &table.policies)),
            ));
        }
        for permissions in &crate::catalogue::granted_permissions(&self.conn).await? {
            wanted.extend(crate::values::creator_checked(
                permissions
                    .iter()
                    .map(|(name, policies)| (name.as_str(), policies)),
            ));
        }
        let existing: BTreeSet<String> = {
            let mut statement = self
                .conn
                .prepare("SELECT name FROM sqlite_master WHERE type = 'index'", false)
                .map_err(storage)?;
            statement
                .query_map([], |row| row.get::<_, String>(0))
                .await
                .map_err(storage)?
                .collect::<BTreeSet<String>>()
                .await
                .map_err(storage)?
        };
        let physical = self.physical();
        let index = crate::values::CREATOR_INDEX.map(str::to_owned);
        let mut missing = BTreeMap::new();
        for name in &wanted {
            for schema in &schemas {
                let Ok(table) = schema.table(name) else {
                    continue;
                };
                if physical.tables.contains_key(&table.stored)
                    && !existing.contains(&table.index_name(&index))
                {
                    missing
                        .entry(table.stored.clone())
                        .or_insert_with(|| table.index_ddl(&index));
                }
            }
        }
        self.creator_missing.replace(missing);
        Ok(())
    }

    /// When a tick next has creator index work: `None` when there is none
    /// (the store was not written since it opened, or nothing is missing
    /// and nothing is due a recomputation), `Some(0)` when it is due now,
    /// else the milliseconds until a failed step's retry.
    fn creator_index_due_in_ms(&self) -> Option<u64> {
        if !self.creator_armed.get()
            || (!self.creator_stale.get() && self.creator_missing.borrow().is_empty())
        {
            return None;
        }
        let Some(at) = self.creator_retry_at.get() else {
            return Some(0);
        };
        let wait = at.saturating_sub(self.now_ms());
        // A clock set back past the longest wait: due now, not stuck.
        Some(if wait > CREATOR_RETRY_MS.1 {
            0
        } else {
            wait.max(0) as u64
        })
    }

    /// Claim this tick's creator step if one is due: its retry is pushed
    /// back (doubling with each claim in a row, up to
    /// [`CREATOR_RETRY_MS`]) until [`Self::build_next_creator_index`]
    /// completes it. A tick that fails before the step, or a step that
    /// fails, leaves the retry pushed back.
    fn claim_creator_step(&self) -> bool {
        if self.creator_index_due_in_ms() != Some(0) {
            return false;
        }
        let failures = self.creator_failures.get();
        let (first, longest) = CREATOR_RETRY_MS;
        let wait = first.saturating_mul(1 << failures.min(20)).min(longest);
        self.creator_failures.set(failures.saturating_add(1));
        self.creator_retry_at
            .set(Some(self.now_ms().saturating_add(wait)));
        true
    }

    /// Build one missing creator-code index, in a scope of its own, once
    /// the store has been written since it opened (by a write, its
    /// creation, an admission or a deploy, which only mark the index
    /// missing): each tick builds at most one table's, so the build stalls
    /// no write, admission or deploy, and an index on a large table holds up
    /// the writer for one table at a time. An open and a store that is
    /// opened, read and ticked but never written keep the file. Until a
    /// table has its index, its creator checks read the same rows and scan.
    /// A build that fails is logged and given up until the store next opens,
    /// admits a version or takes a deploy.
    ///
    /// It runs as a claimed step ([`Self::claim_creator_step`]): it first
    /// recomputes the missing set if that is stale. A failed recomputation
    /// is logged and leaves the claim's retry in place; once it succeeds
    /// the retry is cleared.
    async fn build_next_creator_index(&self) {
        if self.creator_stale.get() {
            if let Err(error) = self.refresh_creator_indexes().await {
                tracing::warn!(
                    failures = self.creator_failures.get(),
                    "could not find which creator indexes are missing; retrying later: {error}"
                );
                return;
            }
            self.creator_stale.set(false);
        }
        self.creator_failures.set(0);
        self.creator_retry_at.set(None);
        let Some((table, ddl)) = self
            .creator_missing
            .borrow()
            .first_key_value()
            .map(|(table, ddl)| (table.clone(), ddl.clone()))
        else {
            return;
        };
        let conn = self.conn.clone();
        let built = conn
            .db_scope("jazz_creator_index", async || {
                execute_script(&self.conn, &ddl).await
            })
            .await;
        // Built or not, the table leaves the queue: a build that fails (a
        // storage quota, a name in the way) is not retried on every tick
        // nor holds up the tables behind it. Its creator checks keep
        // scanning, and the next open, admission or deploy tries again.
        self.creator_missing.borrow_mut().remove(&table);
        if let Err(error) = built {
            tracing::warn!(
                table = %table,
                "skipping the creator index of a table, which could not be built: {error}"
            );
        }
    }

    async fn write_admission_steps(
        &self,
        target: &Schema,
        cells: Vec<crate::names::LensCell>,
        nulls: Vec<crate::null_defaults::NullDefault>,
        current: bool,
    ) -> Result<(), Error> {
        self.take_null_defaults(&nulls).await?;
        // Variants are tagged before any DDL, so an enum column added with
        // a default stores the default's tag. A new copy starts with its
        // source's tags.
        for cell in &cells {
            if let crate::names::LensCellRule::Copy(source) = &cell.rule {
                self.names()
                    .copy_tags(&self.conn, &cell.table, source, &cell.column)
                    .await?;
            }
        }
        self.names().mint(&self.conn, target).await?;
        // The current schema's declaration order is tag order, before any
        // DDL, so a column added with a default stores the default's tag.
        if current {
            self.align_tags(target).await?;
        }
        let ddl = {
            let mut physical = self.physical.borrow_mut();
            let physical = Rc::make_mut(&mut *physical);
            match &mut *self.deferred_ddl.borrow_mut() {
                Some(deferred) => {
                    physical.union_deferred(target, deferred)?;
                    #[cfg(any(test, feature = "testing"))]
                    crate::values::note_deferred_tables(self.conn.key(), Some(deferred));
                    None
                }
                None => Some(physical.union(target)?),
            }
        };
        // Tables whose DDL is deferred hold no rows: no copy to fill.
        if let Some(ddl) = ddl {
            execute_script(&self.conn, &ddl).await?;
            // New tables join the commit seq row before anything writes to
            // them.
            self.cover_commit_seq_now().await?;
            // A new copy holds its source's values, in every row version.
            for cell in &cells {
                if let crate::names::LensCellRule::Copy(source) = &cell.rule {
                    self.fill_copy(&cell.table, &cell.column, source).await?;
                }
            }
        }
        let mut names = self.names();
        let next = Rc::make_mut(&mut names);
        next.admit(&self.conn, target).await?;
        next.record_lens_cells(&self.conn, cells).await?;
        self.names.replace(names);
        Ok(())
    }

    /// Record `defaults` in the file, and read by them from now on.
    async fn take_null_defaults(
        &self,
        defaults: &[crate::null_defaults::NullDefault],
    ) -> Result<(), Error> {
        if defaults.is_empty() {
            return Ok(());
        }
        let mut names = self.names();
        Rc::make_mut(&mut names).add_null_defaults(defaults)?;
        crate::null_defaults::NullDefaults::record(&self.conn, defaults).await?;
        names.publish_null_defaults();
        self.names.replace(names);
        Ok(())
    }

    /// Fill copy `column` of stored table `table`, in every row version,
    /// from `source`. An enum copy's tags are its own: a source cell is
    /// mapped to the copy's tag for the same name, which is the same tag
    /// unless the copy's column had tags before.
    async fn fill_copy(&self, table: &str, column: &str, source: &str) -> Result<(), Error> {
        let (from, to) = (
            self.names().tags().column(table, source),
            self.names().tags().column(table, column),
        );
        let arms: String = {
            let (from, to) = (from.borrow(), to.borrow());
            from.iter()
                .filter_map(|(tag, name)| {
                    let copied = to.tag(name)?;
                    (copied != tag).then(|| format!(" WHEN {tag} THEN {copied}"))
                })
                .collect()
        };
        self.write_enum_cells(table, column, source, &arms).await
    }

    /// Renumber the tags of every enum column of `schema` (the current
    /// schema) so its declared variants are in tag order (see
    /// [`crate::names::Names::align`]), rewriting each changed column's
    /// cells in every row version.
    async fn align_tags(&self, schema: &Schema) -> Result<(), Error> {
        let mut renumbered = BTreeSet::new();
        for table in schema.tables.values() {
            for column in &table.columns {
                let Some(variants) = &column.variants else {
                    continue;
                };
                let changed = self
                    .names()
                    .align(&self.conn, &table.stored, &column.stored, variants)
                    .await?;
                // A column not stored yet, or whose table is not created
                // yet, has no cells.
                let stored = self.deferred_ddl.borrow().is_none()
                    && self
                        .physical()
                        .tables
                        .get(&table.stored)
                        .is_some_and(|t| t.columns.iter().any(|c| c.stored == column.stored));
                if changed.is_empty() || !stored {
                    continue;
                }
                let arms: String = changed
                    .iter()
                    .map(|(old, new)| format!(" WHEN {old} THEN {new}"))
                    .collect();
                self.write_enum_cells(&table.stored, &column.stored, &column.stored, &arms)
                    .await?;
                if self
                    .names()
                    .null_defaults()
                    .has_column(&table.stored, &column.stored)
                {
                    renumbered.insert(table.stored.clone());
                }
            }
        }
        // An index over a null default holds the default's tag.
        for table in &renumbered {
            let prefix = format!("{table}{}(", crate::values::NULL_READ_INDEX);
            for index in crate::schema_objects::indexes_of(&self.conn, table).await? {
                if index.starts_with(&prefix) {
                    execute_script(&self.conn, &format!("DROP INDEX {};\n", quote(&index))).await?;
                }
            }
        }
        if !renumbered.is_empty() {
            self.build_null_read_indexes().await?;
        }
        Ok(())
    }

    /// Set enum column `column` of stored table `table`, in every row
    /// version, to `source`'s cells with each tag `arms` (`WHEN old THEN
    /// new` arms) names mapped.
    async fn write_enum_cells(
        &self,
        table: &str,
        column: &str,
        source: &str,
        arms: &str,
    ) -> Result<(), Error> {
        let array = self
            .names()
            .stored_type(table, source)
            .is_some_and(crate::values::is_array_type);
        for stored in [table.to_owned(), format!("{table}__h")] {
            let source_sql = format!("{}.{}", quote(&stored), quote(source));
            let value = match (arms.is_empty(), array) {
                (true, _) => source_sql,
                (false, false) => format!("(CASE {source_sql}{arms} ELSE {source_sql} END)"),
                (false, true) => format!(
                    "CASE WHEN {source_sql} IS NULL THEN NULL ELSE (SELECT json_group_array(\
                     CASE j.value{arms} ELSE j.value END ORDER BY j.key) \
                     FROM json_each({source_sql}) AS j) END"
                ),
            };
            self.conn
                .execute(
                    &format!("UPDATE {} SET {} = {value}", quote(&stored), quote(column)),
                    [],
                )
                .await
                .map_err(storage)?;
        }
        Ok(())
    }
}

/// A version made current may not drop a branch column of the current
/// one (SPEC 4, INV-BVIEW-19): an older version admitted beside it names
/// that column by its default. The other branch-column changes are refused
/// for every admitted version ([`crate::names::Names::check_branches`]).
/// A branch column `next` keeps by name but stores elsewhere (its type
/// changed) is refused: `current`'s rows are keyed by the old one.
fn check_branch_retype(current: &Table, next: &Table) -> Result<(), Error> {
    for column in &current.branch_by {
        let stored = current.stored_name(column);
        if let Some(kept) = next.columns.iter().find(|c| c.name == *column)
            && kept.stored != stored
        {
            return Err(unsupported(format!(
                "changing the type of branch column {}.{column}",
                next.name
            )));
        }
    }
    Ok(())
}

fn check_branch_removal(current: &Table, next: &Table) -> Result<(), Error> {
    for column in &current.branch_by {
        let stored = current.stored_name(column);
        if !next.columns.iter().any(|c| c.stored == stored) {
            return Err(unsupported(format!(
                "removing branch column {}.{column}",
                next.name
            )));
        }
    }
    Ok(())
}

/// Whether a policy reads rows besides the one it decides on.
fn policy_reads_other_rows(policy: &PolicyExpr) -> bool {
    match policy {
        PolicyExpr::Exists { .. }
        | PolicyExpr::ExistsRel { .. }
        | PolicyExpr::Inherits { .. }
        | PolicyExpr::InheritsReferencing { .. }
        | PolicyExpr::InheritsFrom { .. } => true,
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => parts.iter().any(policy_reads_other_rows),
        PolicyExpr::Not(inner) => policy_reads_other_rows(inner),
        _ => false,
    }
}

fn delta(
    reset: bool,
    added: Vec<SubscriptionOutputRow>,
    updated: Vec<SubscriptionOutputRow>,
    removed: Vec<RemovedRow>,
) -> SubscriptionEvent {
    SubscriptionEvent::Delta {
        reset,
        publishable: true,
        added,
        updated,
        removed,
        settled: true,
        tier: DurabilityTier::Local,
        coalesced: false,
        unreadable: None,
    }
}

/// The identity of a write inside a transaction opened as `tx`: its own
/// options may not choose another.
fn in_transaction(own: WriteIdentity, tx: WriteIdentity) -> Result<WriteIdentity, Error> {
    if own != WriteIdentity::Database {
        return Err(Error::new(
            ErrorCode::Schema,
            "transaction identity is selected when the transaction is opened",
        ));
    }
    Ok(tx)
}

impl<Driver: SqlConnection + Send> Drop for Store<Driver> {
    fn drop(&mut self) {
        // An abandoned handle's overlay never reaches the file.
        self.settle_overlay();
        // Before `conn` closes, so it closes last and checkpoints the WAL.
        self.chunks.close_reader();
        crate::values::forget_tag_undo(&self.conn);
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    fn require_mutation_admission(&self) -> Result<(), Error> {
        if self.mutation_admission_closed.get() {
            return Err(Error::new(
                ErrorCode::Closed,
                "database is closing or closed",
            ));
        }
        Ok(())
    }

    /// Published bundle `id`, resolved: the write version it selects and
    /// that version governed by the bundle's policies. `None` when this
    /// store has no such bundle, or has not admitted its write version.
    ///
    /// A bundle selects a structural schema by hash, and several hashes
    /// compile to one version (defaults and indexes do not change it): the
    /// bundle's schema is read from the catalogue, and only its version
    /// must be admitted, whichever of its hashes this store admitted or
    /// opened under. It is named by that version's stored names, and
    /// sessions pinned to it that declare no other version read and write
    /// by it, so by its own defaults (see `Store::governed_by`).
    async fn bundle(
        &self,
        id: &crate::catalogue::BundleId,
    ) -> Result<Option<(crate::ids::SchemaVersionId, Rc<Schema>)>, Error> {
        if let Some(found) = self.bundles.borrow().get(id) {
            return Ok(Some(found.clone()));
        }
        let Some((hash, permissions)) = crate::catalogue::bundle(&self.conn, id).await? else {
            return Ok(None);
        };
        let held = self
            .admitted()
            .iter()
            .map(|(_, schema)| schema)
            .find(|schema| crate::catalogue::structural_hash(schema.public_schema()) == hash)
            .map(|schema| schema.public_schema().clone());
        let structural = match held {
            Some(structural) => structural,
            None => match crate::catalogue::schema(&self.conn, &hash).await? {
                Some(structural) => structural,
                None => return Ok(None),
            },
        };
        let mut public = structural;
        for (name, table) in public.iter_mut() {
            table.policies = permissions.get(name).cloned().unwrap_or_default();
        }
        let governing = JazzSchema::new(&public).map_err(|error| {
            Error::new(
                ErrorCode::Schema,
                format!("bundle {id} does not compile: {error}"),
            )
        })?;
        let version = governing.version_id();
        let admitted = version == self.owner_version.get()
            || self.admitted().iter().any(|(id, _)| *id == version);
        if !admitted || self.names().get(&version).is_none() {
            return Ok(None);
        }
        let mut named = self.named(&governing);
        named.bundle = Some(*id);
        let resolved = (version, Rc::new(named));
        self.bundles.borrow_mut().insert(*id, resolved.clone());
        Ok(Some(resolved))
    }

    /// What [`Db::governed_view`] serves each admitted version by, as of
    /// now. Each version is compiled on first use, not here: most versions
    /// of a long lineage are never served, and a compiled one is large.
    fn governed_versions(&self) -> PublishedVersions {
        PublishedVersions {
            names: self.names(),
            admitted: self.admitted(),
            owner: self.owner(),
            owner_version: self.owner_version.get(),
            built: HashMap::new(),
        }
    }

    fn named(&self, schema: &JazzSchema) -> Schema {
        match self.names().get(&schema.version_id()) {
            Some(names) => Schema::stored_as(schema, names, self.names().tags()),
            None => Schema::new(schema, self.names().tags()),
        }
    }

    /// The current schema named by stored names: the schema replicated
    /// writes travel and apply by (see [`Schema::stored_view`]).
    fn stored_view(&self) -> Rc<Schema> {
        // The view keeps the physical schema it was built from, so another
        // admission replaces that one rather than changing it in place: a
        // version that adds no column can still change how one merges.
        let (owner, physical, latest) = (self.owner(), self.physical(), self.retention());
        let mut cached = self.stored_view.borrow_mut();
        if let Some((built, from, kept, view)) = &*cached
            && *built == Rc::as_ptr(&owner)
            && Rc::ptr_eq(from, &physical)
            && Rc::ptr_eq(kept, &latest)
        {
            return view.clone();
        }
        let view = Rc::new(Schema::stored_view(&owner, &physical, &latest));
        *cached = Some((Rc::as_ptr(&owner), physical, latest, view.clone()));
        view
    }

    /// Encode an already resolved write for upload. The source defaults
    /// travel with creation writes; neither names nor layouts are resolved here.
    async fn upload_op(&self, prepared: &PreparedWrite) -> Result<StagedOp, Error> {
        let write = &*prepared.layout;
        let op = &prepared.op;
        if write.stored_names {
            return Ok(op.clone());
        }
        let table = &write.table;
        // The columns this version's lineage dropped, with their backwards
        // defaults: a receiver cannot tell which lenses a writer descends
        // from, so the writer names them (SPEC 8.9).
        let version = write.version;
        let mut dropped = BTreeMap::new();
        if self.names().has_lens_cells() {
            let physical_schema = self.physical();
            let physical = physical_schema.tables.get(&table.stored);
            for (column, default) in self.names().lens_cells(&version, table).1 {
                let Some(stored) = physical.and_then(|physical| physical.column(&column)) else {
                    continue;
                };
                let value = crate::values::column_from_sql(stored, default.as_ref(), &self.chunks)
                    .await?
                    .unwrap_or(Value::Nullable(None));
                dropped.insert(column, value);
            }
        }
        // What a write that creates its row gives the columns it leaves out:
        // its version's defaults (branch columns stay as given: the target,
        // or else the column's immutable default, keys the row,
        // INV-BVIEW-19) and the dropped columns' backwards defaults.
        let created = |cells: &BTreeMap<String, Value>| -> BTreeMap<String, Value> {
            let mut created = BTreeMap::new();
            for column in &table.columns {
                if cells.contains_key(&column.name) || table.branch_by.contains(&column.name) {
                    continue;
                }
                let value = match &column.default {
                    Some(default) => default.clone(),
                    None if column.nullable() => Value::Nullable(None),
                    None => continue,
                };
                created.insert(column.stored.clone(), value);
            }
            created.extend(dropped.clone());
            created
        };
        let mut created = match op {
            StagedOp::Insert(_, cells, _) | StagedOp::Upsert(_, _, cells, _, _) => created(cells),
            _ => BTreeMap::new(),
        };
        self.chunk_large_defaults(table, &mut created).await?;
        let mut stored = op.clone();
        match &mut stored {
            StagedOp::Insert(_, cells, _) => cells.extend(created),
            // What the write itself gives a created row (the cells the
            // encryption hooks sealed for it) wins over the defaults.
            StagedOp::Upsert(_, _, _, extra, _) => {
                let given = std::mem::replace(extra, created);
                extra.extend(given);
            }
            _ => {}
        }
        Ok(stored)
    }

    /// Chunk the defaults a creation write fills in above their column's
    /// inline threshold, as [`Self::chunk_large_cells`] chunks the values a
    /// write gives: each travels as a reference to its tree, whose nodes are
    /// stored here and marked unpushed, so they go up as chunks ahead of the
    /// op rather than whole inside it with every row created (jazz#6329).
    /// Storing is idempotent: the row's own cell (see [`Self::bind_cell`])
    /// usually stored the same tree already. A store that uploads nothing
    /// (not a replica) and a latest-only table (which holds inline values
    /// only, and refuses a value this large) keep the default as it is.
    /// `created` is keyed by stored column; dropped columns' backwards
    /// defaults, stored as the lens gave them, are left as they are.
    async fn chunk_large_defaults(
        &self,
        table: &Table,
        created: &mut BTreeMap<String, Value>,
    ) -> Result<(), Error> {
        if self.client().is_none() || self.latest_only(&table.stored) {
            return Ok(());
        }
        for column in &table.columns {
            if !crate::large::large_capable(column) {
                continue;
            }
            let Some(mut value) = created.get_mut(&column.stored) else {
                continue;
            };
            while let Value::Nullable(Some(inner)) = value {
                value = inner;
            }
            let logical = match &*value {
                Value::String(text) => text.as_bytes(),
                Value::Bytes(bytes) => bytes.as_slice(),
                _ => continue,
            };
            if logical.len() <= crate::large::inline_max(column) {
                continue;
            }
            let prepared = jazz_types::large_values::prepare(crate::large::kind(column), logical)
                .map_err(|e| rejected(format!("`{}`: {e}", column.name)))?;
            crate::large::store(&self.conn, &self.chunks, &prepared, true).await?;
            *value = Value::Large(Box::new(prepared.value_ref));
        }
        Ok(())
    }

    /// The null defaults (SPEC 10.11) the lenses into `target` set.
    ///
    /// `target` reads by a lens's `RequireColumn` default, and a column it
    /// goes on requiring by its source's.
    fn lens_null_defaults(
        &self,
        target: &Schema,
        lenses: &[MigrationLens],
    ) -> Result<Vec<crate::null_defaults::NullDefault>, Error> {
        use crate::null_defaults::NullDefault;
        let names = self.names();
        let known = names.null_defaults();
        let mut set: Vec<NullDefault> = Vec::new();
        for lens in lenses.iter().filter(|lens| lens.target == target.version) {
            let effects = LensEffects::of(lens)?;
            if known.is_empty() && effects.required.is_empty() {
                continue;
            }
            for table in target.tables.values() {
                for column in &table.columns {
                    let mut add = |default| -> Result<(), Error> {
                        let null = NullDefault {
                            table: table.stored.clone(),
                            column: column.stored.clone(),
                            since: target.version,
                            default,
                        };
                        match set
                            .iter()
                            .find(|other| other.table == null.table && other.column == null.column)
                        {
                            Some(other) if other.default == null.default => {}
                            Some(_) => return Err(other_null_default(table, column)),
                            None => set.push(null),
                        }
                        Ok(())
                    };
                    let source = known.of(&lens.source, &table.stored, &column.stored);
                    let asked = effects
                        .required
                        .get(&(table.name.clone(), column.name.clone()));
                    let Some(asked) = asked else {
                        if let Some(default) = source.filter(|_| !column.nullable()) {
                            // A change to a stored null has no number to add to.
                            if column.merge != crate::schema::MergeStrategy::Lww {
                                return Err(unsupported(format!(
                                    "a merge strategy on {}.{}, which reads a null as a default since a migration made it required; add a new column for it",
                                    table.name, column.name
                                )));
                            }
                            add(default.clone())?;
                        }
                        continue;
                    };
                    if column.nullable() {
                        return Err(schema_error(format!(
                            "a lens makes {}.{} required, but its target declares it optional",
                            table.name, column.name
                        )));
                    }
                    let default = null_default_cell(table, column, asked)?;
                    if source.is_some_and(|source| *source != default) {
                        return Err(other_null_default(table, column));
                    }
                    add(default)?;
                }
            }
        }
        Ok(set)
    }

    /// Build again the indexes over null defaults ([`Table::null_read_indexes`])
    /// of every version, which are otherwise built as it is admitted.
    async fn build_null_read_indexes(&self) -> Result<(), Error> {
        let mut schemas = vec![self.named(&self.owner().jazz)];
        schemas.extend(self.admitted().iter().map(|(_, jazz)| self.named(jazz)));
        let mut ddl: Vec<String> = schemas
            .iter()
            .flat_map(|schema| schema.tables.values())
            .flat_map(Table::null_read_indexes)
            .collect();
        ddl.sort_unstable();
        ddl.dedup();
        if let Some(deferred) = &mut *self.deferred_ddl.borrow_mut() {
            deferred.after(&ddl.concat());
            return Ok(());
        }
        execute_script(&self.conn, &ddl.concat()).await
    }

    /// The lens cells the lenses into `target` make on this store: a copy
    /// not stored yet, and each dropped column. Only lenses from a version
    /// this store admitted count: a store without the source holds no row
    /// an older version wrote.
    fn lens_cells(
        &self,
        target: &Schema,
        lenses: &[MigrationLens],
    ) -> Result<Vec<crate::names::LensCell>, Error> {
        use crate::names::{LensCell, LensCellRule};
        let version = target.jazz.version_id();
        let mut cells = Vec::new();
        for lens in lenses.iter().filter(|lens| lens.target == version) {
            // Only copies and drops make cells: a lens without either needs
            // no source schema, and naming one costs a pass over every
            // table, at each version of a long lineage.
            if !lens.table_lenses.iter().any(|table_lens| {
                table_lens
                    .ops
                    .iter()
                    .any(|op| matches!(op, LensOp::CopyColumn { .. } | LensOp::DropColumn { .. }))
            }) {
                continue;
            }
            let source = if lens.source == self.owner_version.get() {
                (*self.owner()).clone()
            } else {
                match self.admitted().iter().find(|(id, _)| *id == lens.source) {
                    Some((_, jazz)) => self.named(jazz),
                    None => continue,
                }
            };
            for table_lens in &lens.table_lenses {
                let (Some(from), Some(to)) = (
                    source.tables.get(&table_lens.source_table),
                    target.tables.get(&table_lens.target_table),
                ) else {
                    continue;
                };
                for op in &table_lens.ops {
                    match op {
                        LensOp::CopyColumn {
                            from: column,
                            to: copy,
                        } => {
                            let Some(source_column) = from.column(column) else {
                                return Err(schema_error(format!(
                                    "lens copies `{}.{column}`, but the source has no `{column}`",
                                    from.name
                                )));
                            };
                            if from.column(copy).is_some() {
                                return Err(schema_error(format!(
                                    "lens copies `{}.{column}` into `{copy}`, which the source already has",
                                    from.name
                                )));
                            }
                            let Some(copy_column) = to.column(copy) else {
                                return Err(schema_error(format!(
                                    "lens copies `{}.{column}` into `{copy}`, which `{}` lacks",
                                    from.name, to.name
                                )));
                            };
                            if copy_column.ty != source_column.ty {
                                return Err(unsupported(format!(
                                    "copying {}.{column} into a column of another type",
                                    from.name
                                )));
                            }
                            let physical_schema = self.physical();
                            let stored = physical_schema.tables.get(&to.stored);
                            if stored
                                .is_none_or(|stored| stored.column(&copy_column.stored).is_none())
                            {
                                cells.push(LensCell {
                                    table: to.stored.clone(),
                                    column: copy_column.stored.clone(),
                                    since: version,
                                    rule: LensCellRule::Copy(source_column.stored.clone()),
                                });
                            }
                        }
                        LensOp::DropColumn {
                            column,
                            backwards_default,
                        } => {
                            let Some(dropped) = from.column(column) else {
                                return Err(schema_error(format!(
                                    "lens drops `{}.{column}`, but the source has no `{column}`",
                                    from.name
                                )));
                            };
                            if to.columns.iter().any(|c| c.stored == dropped.stored) {
                                continue;
                            }
                            let default = crate::values::to_sql(backwards_default)?
                                .ok_or_else(|| unsupported("a NaN backwards default"))?;
                            cells.push(LensCell {
                                table: to.stored.clone(),
                                column: dropped.stored.clone(),
                                since: version,
                                rule: LensCellRule::Dropped(default),
                            });
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(cells)
    }

    /// Runs a write through the statement cache. Writes to app tables
    /// fire the large-value refcount triggers, so preparing one compiles
    /// those trigger programs too; re-preparing per row dominated bulk
    /// writes.
    async fn exec<P: crate::storage::Params>(
        &self,
        sql: &str,
        params: P,
    ) -> crate::storage::SqlResult<usize> {
        self.conn.prepare(sql, true)?.execute(params).await
    }

    fn session(&self, author: AuthorSubject) -> Session {
        Session::for_author(
            author,
            self.claims
                .borrow()
                .get(&author)
                .cloned()
                .unwrap_or_default(),
        )
    }

    /// The session `principal` is checked as: with its own claims, or
    /// those bound to its author.
    fn session_of(&self, principal: &Principal) -> Session {
        match &principal.claims {
            Some(claims) => Session::for_author(principal.author, (**claims).clone()),
            None => self.session(principal.author),
        }
    }

    /// The claims `principal` is checked with ([`Self::session_of`]).
    fn claims_of(&self, principal: &Principal) -> Option<BTreeMap<String, Value>> {
        match &principal.claims {
            Some(claims) => Some((**claims).clone()),
            None => self.claims.borrow().get(&principal.author).cloned(),
        }
    }

    /// Sessions for a read: (policy subject, claim source).
    fn read_sessions(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
    ) -> (Option<Session>, Session) {
        let claims_for = |author: AuthorSubject| match prepared.fixed_claims_for(author) {
            Some(claims) => Session::for_author(author, claims.clone()),
            None => self.session(author),
        };
        let policy = identity.map(claims_for);
        let claims = policy
            .clone()
            .unwrap_or_else(|| claims_for(self.identity.author));
        (policy, claims)
    }

    async fn read_namespace(&self, prepared: &PreparedQuery) -> Result<Option<[u8; 16]>, Error> {
        self.identity_namespace(prepared.source_schema(&self.owner()).policy_schema())
            .await
    }

    fn compile(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        namespace: Option<[u8; 16]>,
    ) -> Result<Compiled, Error> {
        let (policy, claims) = self.read_sessions(prepared, identity);
        let compiled = self
            .read_ctx(
                &self.owner(),
                prepared,
                policy.as_ref(),
                &claims,
                read,
                namespace,
            )
            .compile_query(&prepared.query, read.include_deleted)?;
        self.refuse_unanswerable_read(&compiled, read)?;
        Ok(compiled)
    }

    /// Refuses a compiled read this store can't answer as asked, at a past
    /// cut or over history: of a latest-only table, or of a table whose
    /// deleted rows it purges. Every read path runs it after compiling, the
    /// one-shot reads (`compile`) and the subscriptions alike
    /// (`compile_tracked`), so a subscription is refused exactly as `all`
    /// is and never misses what the store dropped.
    pub(crate) fn refuse_unanswerable_read(
        &self,
        compiled: &Compiled,
        read: &ReadSpec,
    ) -> Result<(), Error> {
        self.refuse_latest_only_cut(compiled, read)?;
        self.refuse_purged_cut(compiled, read)
    }

    /// A read of a table whose deleted rows this authority purges, at a cut
    /// below its newest purged delete, would show a row deleted after the
    /// cut as never there; a history read of one would miss every purged
    /// row. Both are refused rather than answered with another state
    /// ([`purge`]). In a serializable transaction the cut is its snapshot,
    /// and a retry reads a newer one. A history read is refused by a store
    /// marked as the authority, which may purge at any tick, and by any
    /// store that holds a purge: one an authority purged in, opened again
    /// unmarked. A read below a purge is refused wherever the store holds
    /// one, since those rows are gone.
    fn refuse_purged_cut(&self, compiled: &Compiled, read: &ReadSpec) -> Result<(), Error> {
        let tables = &compiled.tables;
        if compiled.versioned
            && let Some(stored) = tables.iter().find(|table| {
                self.is_purged_table(table)
                    && (self.authority.get() || self.purged_through(table).is_some())
            })
        {
            let owner_schema = self.owner();
            let name = owner_schema
                .by_stored(stored)
                .map_or(stored.as_str(), |t| &t.name);
            return Err(unsupported(format!(
                "reading the history of `{name}`, whose deleted rows the server purges"
            )));
        }
        let Some(cut) = read.cut.as_ref().filter(|_| !read.settled_only) else {
            return Ok(());
        };
        match self.purged_past(tables, cut.seq) {
            Some(name) if read.in_transaction => Err(conflict(format!(
                "the server purged deleted rows of `{name}` after the transaction's snapshot"
            ))),
            // Permanent, unlike a snapshot this store has not observed yet:
            // the purged rows never come back, so a retry cannot succeed.
            Some(name) => Err(crate::values::query_error(format!(
                "this snapshot can't be read: the server purged deleted rows of `{name}` after it"
            ))),
            None => Ok(()),
        }
    }

    /// A read at a past cut (a serializable snapshot, a snapshot reference,
    /// an explicit seq) needs the versions a latest-only table drops, so it
    /// is refused rather than answered from another version (SPEC 4 §4.9,
    /// `INV-HIST-27`). A replica's settled read is not a past cut: it
    /// reads the superseded version the table keeps.
    fn refuse_latest_only_cut(&self, compiled: &Compiled, read: &ReadSpec) -> Result<(), Error> {
        let past = read.cut.is_some() && !read.settled_only;
        if !past && !compiled.versioned {
            return Ok(());
        }
        // The reading schema may predate the deploy that made the table
        // latest-only: the store's retention decides, not its declaration.
        match compiled.tables.iter().find(|table| self.latest_only(table)) {
            Some(stored) => {
                let owner_schema = self.owner();
                let name = owner_schema
                    .by_stored(stored)
                    .map_or(stored.as_str(), |t| &t.name);
                Err(unsupported(match past {
                    true => format!("reading latest-only table `{name}` at a snapshot"),
                    false => format!("reading the history of latest-only table `{name}`"),
                }))
            }
            None => Ok(()),
        }
    }

    /// The compile context of a read of `prepared` (or of one of its
    /// relations) as `policy`, with `claims`, per `read`.
    fn read_ctx<'s>(
        &'s self,
        owner: &'s Rc<Schema>,
        prepared: &'s PreparedQuery,
        policy: Option<&'s Session>,
        claims: &'s Session,
        read: &ReadSpec,
        namespace: Option<[u8; 16]>,
    ) -> Ctx<'s> {
        let schema = prepared.source_schema(owner);
        Ctx::new(schema, policy, claims, &prepared.binding)
            .with_short_statements(self.short_statements())
            .with_namespace(namespace)
            .with_view(read.view.clone())
            .with_withheld(
                self.withheld.borrow().clone(),
                self.withheld_positioned.get(),
            )
            .with_cut(read.cut.clone(), read.settled_only)
            .with_history_origin(self.history_origin())
    }

    /// Whether the storage has managed storage's limits, which it shows by
    /// how few parameters a statement takes: one of them is the statement's
    /// length ([`Ctx::with_short_statements`]).
    pub(crate) fn short_statements(&self) -> bool {
        !self.conn.max_parameters().is_ok_and(|most| most > 100)
    }

    /// The node history reads name this store's own commits by: set on the
    /// authority only (see `compile::Ctx::history_origin`).
    fn history_origin(&self) -> Option<[u8; 16]> {
        self.client()
            .is_none()
            .then(|| *self.identity.node.as_bytes())
    }

    async fn run(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
    ) -> Result<Vec<CurrentRow>, Error> {
        Ok(self.run_with_deps(prepared, identity, read).await?.0)
    }

    /// [`Store::run`] for a reader: the rows leave the store, so the
    /// encryption hooks open them first. A `strict` read fails rather than
    /// leave out a row it cannot open (protocol §4.4).
    async fn run_for_reader(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        strict: bool,
    ) -> Result<Vec<CurrentRow>, Error> {
        Ok(self
            .run_for_reader_reporting(prepared, identity, read, strict)
            .await?
            .0)
    }

    /// [`Store::run_for_reader`], with the rows the encryption hooks left
    /// out because they could not open them (none without hooks, and none
    /// for a strict read, which fails instead).
    async fn run_for_reader_reporting(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        strict: bool,
    ) -> Result<(Vec<CurrentRow>, Vec<UnreadableRow>), Error> {
        let mut rows = self.run(prepared, identity, read).await?;
        // Boxed: opening rows (and gathering encrypted text merges) stays
        // off the stack of every read's future.
        let unreadable = Box::pin(self.open_read(prepared, read, strict, &mut rows, None)).await?;
        Ok((rows, unreadable))
    }

    /// [`Store::run`] for a caller that uses only each row's identity,
    /// version, deletion, writer and joined rows, never its cells: the
    /// projected cells are not decoded (each reads as `None`), so no chunk
    /// of a large value is read. A partial selection is still refused where
    /// the cell alone says so ([`Store::check_part`]). A session's read at
    /// the authority answers with stored images, not these rows.
    async fn run_without_cells(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
    ) -> Result<Vec<CurrentRow>, Error> {
        let (compiled, _) = self.compile_visible(prepared, identity, read).await?;
        let mut run = crate::slow::Run::default();
        let started = web_time::Instant::now();
        let rows = self
            .execute_sql(
                &compiled.sql,
                &compiled,
                &prepared.query.table,
                &mut run,
                None,
                Decode::Nothing,
            )
            .await?;
        run.elapsed = started.elapsed();
        self.record_slow(&compiled, &prepared.query.table, run, rows.len())
            .await;
        Ok(rows)
    }

    async fn run_with_deps(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
    ) -> Result<(Vec<CurrentRow>, BTreeSet<String>), Error> {
        let (compiled, tables) = self.compile_visible(prepared, identity, read).await?;
        let rows = self.execute(&compiled, &prepared.query.table).await?;
        Ok((rows, tables))
    }

    /// `prepared` compiled for `read` as visible over its tables, and those
    /// tables (its root's and its array relations').
    async fn compile_visible(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
    ) -> Result<(Compiled, BTreeSet<String>), Error> {
        let namespace = self.read_namespace(prepared).await?;
        let mut compiled = self.compile(prepared, identity, read, namespace)?;
        // Array relations are part of a subscription's dependencies, and
        // of the tables its cut is decided over.
        let tables = self.with_relation_tables(prepared, &compiled.tables)?;
        let visible = self.visible_read(read, &tables);
        if let std::borrow::Cow::Owned(visible) = &visible {
            compiled = self.compile(prepared, identity, visible, namespace)?;
        }
        Ok((compiled, tables))
    }

    /// `tables` (a compiled root's) and the stored tables of `prepared`'s
    /// array relations, nested ones too: what a read's cut is decided
    /// over, so its relations read as of the same position as its roots.
    fn with_relation_tables(
        &self,
        prepared: &PreparedQuery,
        tables: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>, Error> {
        fn arrays(
            schema: &Schema,
            out: &mut BTreeSet<String>,
            list: &[crate::query::ArraySubquery],
        ) -> Result<(), Error> {
            for array in list {
                out.insert(schema.stored_table(&array.table)?.to_owned());
                arrays(schema, out, &array.nested_arrays)?;
            }
            Ok(())
        }
        let mut out = tables.clone();
        let owner_schema = self.owner();
        let schema = prepared.source_schema(&owner_schema);
        arrays(schema, &mut out, &prepared.query.array_subqueries)?;
        Ok(out)
    }

    async fn execute(&self, compiled: &Compiled, table: &str) -> Result<Vec<CurrentRow>, Error> {
        self.execute_keyed(compiled, table, None).await
    }

    /// [`Store::execute`]; with `keys`, each row carries an integer after
    /// its writer (a batched relation's parent index), pushed there in row
    /// order.
    async fn execute_keyed(
        &self,
        compiled: &Compiled,
        table: &str,
        keys: Option<&mut Vec<i64>>,
    ) -> Result<Vec<CurrentRow>, Error> {
        let started = web_time::Instant::now();
        let mut run = crate::slow::Run::default();
        let rows = self
            .execute_sql(
                &compiled.sql,
                compiled,
                table,
                &mut run,
                keys,
                Decode::Cells,
            )
            .await?;
        run.elapsed = started.elapsed();
        self.record_slow(compiled, table, run, rows.len()).await;
        Ok(rows)
    }

    /// Note `run` of `compiled` in the slow-query log if it was slow.
    async fn record_slow(
        &self,
        compiled: &Compiled,
        table: &str,
        mut run: crate::slow::Run,
        rows: usize,
    ) {
        if self.slow.borrow().is_slow(run.elapsed) {
            run.rows = rows as u64;
            let schema_version = self
                .conn
                .query_row("PRAGMA schema_version", [], |r| r.get(0))
                .await
                .ok();
            let plan = if self.slow.borrow().needs_plan(&compiled.sql, schema_version) {
                self.query_plan(&compiled.sql, &compiled.params)
                    .await
                    .unwrap_or_else(|error| format!("(no plan: {error})"))
            } else {
                String::new()
            };
            self.slow
                .borrow_mut()
                .record(table, &compiled.sql, run, schema_version, || plan);
        }
    }

    /// SQLite's plan for `sql`, one step per line.
    async fn query_plan(&self, sql: &str, params: &[Sql]) -> Result<String, Error> {
        let mut statement = self
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"), false)
            .map_err(storage)?;
        let mut steps = statement
            .query_map(params_from_iter(params.iter()), |r| r.get::<_, String>(3))
            .await
            .map_err(storage)?;
        let mut plan = Vec::new();
        while let Some(step) = steps.next().await {
            plan.push(step.map_err(storage)?);
        }
        Ok(plan.join("\n"))
    }

    async fn execute_sql(
        &self,
        sql: &str,
        compiled: &Compiled,
        table: &str,
        run: &mut crate::slow::Run,
        mut keys: Option<&mut Vec<i64>>,
        decode: Decode,
    ) -> Result<Vec<CurrentRow>, Error> {
        let mut statement = self.conn.prepare(sql, true).map_err(storage)?;
        // Cached statements keep counting across runs: start this one at 0.
        statement.reset_status(crate::storage::StatementStatus::FullscanStep);
        statement.reset_status(crate::storage::StatementStatus::Sort);
        #[cfg(any(test, feature = "testing"))]
        statement.reset_status(crate::storage::StatementStatus::VmStep);
        let names: Arc<str> = Arc::from(table);
        let types: Arc<[ValueType]> = compiled
            .projection
            .iter()
            .map(|(_, ty, _)| ty.clone())
            .collect();
        let mut rows = statement
            .query(params_from_iter(compiled.params.iter()))
            .await
            .map_err(storage)?;
        let mut out = Vec::new();
        // A replica missing chunks reads on past the first blocked cell, so
        // one round trip asks for every row's missing nodes. The first
        // blocked cell's error is the read's: it says whether the chunks are
        // on their way or were refused.
        let mut blocked: Option<Error> = None;
        // A union's arm labels, shared by their rows.
        let mut arms: Vec<Arc<str>> = Vec::new();
        while let Some(row) = rows.next().await.map_err(storage)? {
            let id: Vec<u8> = if compiled.aggregate {
                // A group's key: the group-by cell, a chunked one by its
                // identity (SPEC 19.11).
                let key = format!("{:?}", Sql::from(row.get_ref(0).map_err(storage)?));
                jazz_types::sha256::hash(key.as_bytes()).as_bytes()[..16].to_vec()
            } else {
                row.get(0).map_err(storage)?
            };
            let at = Pos::from_t(row.get(1).map_err(storage)?);
            let state: i64 = row.get(2).map_err(storage)?;
            // A flat join: the root's version, then each joined row and
            // its version.
            let flat = compiled.joined > 0;
            let version = |at: usize| -> Result<Option<crate::values::SourceVersion>, Error> {
                let Some(tx) = row.get::<_, Option<Vec<u8>>>(at).map_err(storage)? else {
                    return Ok(None);
                };
                let corrupt = || Error::new(ErrorCode::Storage, "transaction identity");
                let (time, node) = tx.split_at_checked(8).ok_or_else(corrupt)?;
                Ok(Some((
                    u64::from_be_bytes(time.try_into().map_err(|_| corrupt())?),
                    crate::ids::NodeUuid(uuid::Uuid::from_slice(node).map_err(|_| corrupt())?),
                )))
            };
            let root_version = if compiled.versioned {
                version(3)?
            } else {
                None
            };
            let joined = (0..compiled.joined)
                .map(|i| {
                    let id: Vec<u8> = row.get(4 + 2 * i).map_err(storage)?;
                    Ok(crate::values::JoinedRow {
                        row: uuid::Uuid::from_slice(&id)
                            .map(RowUuid)
                            .map_err(|e| Error::new(ErrorCode::Storage, e.to_string()))?,
                        version: version(5 + 2 * i)?,
                    })
                })
                .collect::<Result<Arc<[_]>, Error>>()?;
            let union_arm = if compiled.union {
                let label: String = row.get(3).map_err(storage)?;
                Some(match arms.iter().find(|arm| ***arm == *label) {
                    Some(arm) => arm.clone(),
                    None => {
                        let arm: Arc<str> = Arc::from(label);
                        arms.push(arm.clone());
                        arm
                    }
                })
            } else {
                None
            };
            let first = if flat {
                4 + 2 * compiled.joined
            } else {
                3 + usize::from(compiled.versioned) + usize::from(compiled.union)
            };
            let mut cells = Vec::with_capacity(compiled.projection.len());
            for (i, (name, ty, tags)) in compiled.projection.iter().enumerate() {
                let cell = row.get_ref(first + i).map_err(storage)?;
                let part = compiled.partial.get(i).and_then(Option::as_ref);
                let value = if decode == Decode::Nothing {
                    // An invalid range or split still refuses the read (#5502).
                    if let Some(part) = part {
                        self.check_part(ty, cell, part).await?;
                    }
                    None
                } else {
                    let decoded = match part {
                        Some(part) => self.partial_cell(ty, cell, part).await,
                        None => cell_from_sql(ty, tags.as_ref(), cell, &self.chunks).await,
                    };
                    match decoded {
                        Err(error) if crate::large::is_missing(&error) => {
                            blocked.get_or_insert(error);
                            None
                        }
                        value => value?,
                    }
                };
                cells.push((name.clone(), value));
            }
            let writer = if compiled.writer {
                let w: Vec<u8> = row
                    .get(first + compiled.projection.len())
                    .map_err(storage)?;
                Some(Arc::from(w))
            } else {
                None
            };
            if let Some(keys) = keys.as_deref_mut() {
                let at = first + compiled.projection.len() + usize::from(compiled.writer);
                keys.push(row.get(at).map_err(storage)?);
            }
            out.push(CurrentRow {
                table: names.clone(),
                id: RowUuid(
                    uuid::Uuid::from_slice(&id)
                        .map_err(|e| Error::new(ErrorCode::Storage, e.to_string()))?,
                ),
                seq: at,
                writer,
                deleted: state & STATE_DELETED != 0,
                cells: Arc::new(cells),
                types: types.clone(),
                joined,
                version: root_version,
                union_arm,
            });
        }
        drop(rows);
        run.scanned += statement.reset_status(crate::storage::StatementStatus::FullscanStep) as u64;
        run.sorted |= statement.reset_status(crate::storage::StatementStatus::Sort) > 0;
        #[cfg(any(test, feature = "testing"))]
        {
            let steps = statement.reset_status(crate::storage::StatementStatus::VmStep) as u64;
            VM_STEPS.with(|cell| cell.set(cell.get() + steps));
            QUERY_STATEMENTS.with(|cell| cell.set(cell.get() + 1));
        }
        if let Some(error) = blocked {
            return Err(error);
        }
        Ok(out)
    }

    /// Root rows with each array relation nested in a cell under its
    /// column name, read as `identity`.
    async fn nest_relations(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        roots: Vec<CurrentRow>,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.nest_relations_in(prepared, identity, read, roots, None)
            .await
    }

    /// [`Self::nest_relations`] for a live result that keeps its relation
    /// statements in `plans` across runs. They are used only for a read
    /// with no branch view and no cut, and dropped first when what they
    /// were compiled under changed ([`PlanStamp`]). `prepared` may be the
    /// result's own query, narrowed at its root, or with relations pruned
    /// by a scoped re-nest: a kept statement is named by its relation's
    /// path, and a scoped re-nest prunes only optional relations (a level
    /// whose dropped relation is required is read whole), so the children
    /// statement on a path, which reads only the required nested
    /// relations, is the same with or without the pruning.
    async fn nest_relations_kept(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        roots: Vec<CurrentRow>,
        plans: &mut RelationPlans,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.nest_relations_in(prepared, identity, read, roots, Some(plans))
            .await
    }

    /// What a statement compiled now for `prepared`, read as `sessions`
    /// through `read` (no view, no cut), is compiled under.
    fn plan_inputs<'a>(
        &'a self,
        prepared: &'a PreparedQuery,
        sessions: &'a (Option<Session>, Session),
        read: &ReadSpec,
        namespace: Option<[u8; 16]>,
    ) -> PlanInputs<'a> {
        PlanInputs {
            namespace,
            schema: prepared.schema.clone().unwrap_or_else(|| self.owner()),
            sessions,
            withheld: self.withheld.borrow().clone(),
            withheld_positioned: self.withheld_positioned.get(),
            settled_only: read.settled_only,
            include_deleted: read.include_deleted,
            history_origin: self.history_origin(),
            tags: crate::values::tag_epoch(),
        }
    }

    async fn nest_relations_in(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        roots: Vec<CurrentRow>,
        plans: Option<&mut RelationPlans>,
    ) -> Result<Vec<CurrentRow>, Error> {
        if prepared.query.array_subqueries.is_empty() {
            return Ok(roots);
        }
        // Related rows read as of the cut the roots were read through (the
        // same decision, over the same tables; a cut read is its own).
        let namespace = self.read_namespace(prepared).await?;
        let visible;
        let read = if read.position != Position::Current && read.cut.is_none() {
            let compiled = self.compile(prepared, identity, read, namespace)?;
            let tables = self.with_relation_tables(prepared, &compiled.tables)?;
            visible = self.visible_read(read, &tables).into_owned();
            &visible
        } else {
            read
        };
        let mut run = RelationRun::new(self, prepared, identity, read, namespace);
        if let Some(plans) = plans
            && read.view.is_none()
            && read.cut.is_none()
        {
            if !PlanStamp::keep(
                &mut plans.stamp,
                &self.plan_inputs(prepared, &run.sessions, read, namespace),
            ) {
                plans.by.clear();
            }
            run.kept = Some(plans);
        }
        self.nest(
            &mut run,
            &prepared.query.table,
            &prepared.query.array_subqueries,
            roots,
        )
        .await?
        .into_iter()
        .map(ResultNode::into_nested_row)
        .collect()
    }

    /// The related rows `prepared`'s relations nest under `roots` as
    /// `identity` reads them through `read`, by the table each relation
    /// reads: each as `(row, version)`, the version `read` reaches.
    pub(crate) async fn related_versions(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
        roots: Vec<CurrentRow>,
    ) -> Result<BTreeMap<String, Vec<(RowUuid, sync::Pos)>>, Error> {
        fn walk(
            arrays: &[crate::query::ArraySubquery],
            nodes: &[ResultNode],
            out: &mut BTreeMap<String, Vec<(RowUuid, sync::Pos)>>,
        ) {
            for node in nodes {
                for array in arrays {
                    if let Some(ResultRelation::Array(children)) =
                        node.relations.get(&array.column_name)
                    {
                        out.entry(array.table.clone())
                            .or_default()
                            .extend(children.iter().map(|child| (child.row.id, child.row.seq)));
                        walk(&array.nested_arrays, children, out);
                    }
                }
            }
        }
        let mut out = BTreeMap::new();
        if prepared.query.array_subqueries.is_empty() {
            return Ok(out);
        }
        let namespace = self.read_namespace(prepared).await?;
        let mut run = RelationRun::new(self, prepared, identity, read, namespace);
        let nodes = self
            .nest(
                &mut run,
                &prepared.query.table,
                &prepared.query.array_subqueries,
                roots,
            )
            .await?;
        walk(&prepared.query.array_subqueries, &nodes, &mut out);
        for versions in out.values_mut() {
            versions.sort();
            versions.dedup();
        }
        Ok(out)
    }

    /// The rows the first `prefix` staged writes of `batch` write, counted
    /// by stored table: how many rows its overlay can have moved in or
    /// out of a read of each table.
    fn staged_rows(batch: &Batch, prefix: usize) -> Result<BTreeMap<String, usize>, Error> {
        let mut rows: BTreeMap<String, BTreeSet<RowUuid>> = BTreeMap::new();
        let mut unnamed = BTreeMap::<String, usize>::new();
        for prepared in batch.ops.iter().take(prefix) {
            let op = &prepared.op;
            let table = op.table().to_owned();
            match op.row() {
                Some(row) => {
                    rows.entry(table).or_default().insert(row);
                }
                // Each insert without an id is a row of its own.
                None => *unnamed.entry(table).or_default() += 1,
            }
        }
        let mut out: BTreeMap<String, usize> = rows
            .into_iter()
            .map(|(table, rows)| (table, rows.len()))
            .collect();
        for (table, n) in unnamed {
            *out.entry(table).or_default() += n;
        }
        Ok(out)
    }

    /// What a serializable transaction records for a windowed read it made
    /// through its overlay of staged writes, `staged` (rows by stored table,
    /// see [`Self::staged_rows`]); `None` when that is `prepared` itself.
    ///
    /// The recorded read is re-run without the overlay, here at commit and
    /// by the authority. Under a `limit` or `offset`, a staged write can move
    /// a row out of the window the app saw and promote one the recorded
    /// window lacks, so a concurrent change to that row would go unnoticed
    /// (issue 5521). The recorded window is widened to cover every row the
    /// overlay could have promoted. It may hold rows the app did not see:
    /// that can add conflicts, never miss one.
    ///
    /// - When a window's membership and order depend on each row's own
    ///   columns only (row-local filters, root-column order, no joins,
    ///   traversals, inheritance, required includes or relations, no read
    ///   policy that reads other rows), each staged row of the window's
    ///   table moves at most one other row across each edge of the window
    ///   (a write to the same row twice counts once). With `n` such
    ///   rows, the window `[offset, offset + limit)` grows to
    ///   `[offset - min(offset, n), offset + limit + n)`: rows can be pushed
    ///   in from before it (staged inserts or moves ahead of it) as well as
    ///   from after it (staged deletes or moves out of it).
    /// - Otherwise one staged write (to a joined row, a policy's input, a
    ///   child a relation requires) can move any number of rows, and no
    ///   count bounds them. Recording the whole filtered result instead
    ///   would cost what the table holds, not what the read touches, so if
    ///   the transaction wrote a table such a window depends on, the read
    ///   is refused as not supported yet. Without such a write the overlay
    ///   leaves the window as it is and the read records as before.
    ///
    /// Relation (array subquery) windows widen the same way, per parent:
    /// a child row correlates with the parent its version names, so `n`
    /// staged rows of the child table move at most `n` rows across each edge
    /// of any one parent's window.
    fn recorded_window(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        staged: &BTreeMap<String, usize>,
        namespace: Option<[u8; 16]>,
    ) -> Result<Option<PreparedQuery>, Error> {
        if staged.is_empty() || !has_window(&prepared.query) {
            return Ok(None);
        }
        let owner_schema = self.owner();
        let schema = prepared.schema.as_deref().unwrap_or(&owner_schema);
        let policies = schema.policy_schema();
        // A read policy that reads other rows (`EXISTS`, inheritance) admits
        // rows by them, as a join does.
        let policied = |stored: &str| {
            identity.is_some()
                && policies
                    .by_stored(stored)
                    .and_then(|table| table.policy(Operation::Select))
                    .is_some_and(|policy| !row_local_policy(policy))
        };
        // The tables the transaction wrote that the read depends on,
        // found once and only if a window needs them.
        let mut touched: Option<Vec<String>> = None;
        let mut refuse = |window: &str| -> Result<(), Error> {
            if touched.is_none() {
                let tables = self.with_relation_tables(
                    prepared,
                    &self.read_dependencies(prepared, identity, namespace)?,
                )?;
                touched = Some(
                    staged
                        .keys()
                        .filter(|table| tables.contains(*table))
                        .map(|table| {
                            let name = schema.by_stored(table).map_or(table.as_str(), |t| &t.name);
                            format!("`{name}`")
                        })
                        .collect(),
                );
            }
            let written = touched.as_deref().unwrap_or_default();
            if written.is_empty() {
                return Ok(());
            }
            Err(Error::new(
                ErrorCode::Query,
                format!(
                    "Reading a limited or offset window of `{window}` that depends on other \
                     rows (a join, a required include or relation, or a policy that reads \
                     other rows) after writing {} in the same transaction is not supported in \
                     serializable transactions yet",
                    written.join(", ")
                ),
            ))
        };
        let mut query = prepared.query.clone();
        let root = schema.stored_table(&query.table)?;
        if query.limit.is_some() || query.offset > 0 {
            if row_local(&query) && !policied(root) {
                widen(
                    &mut query.limit,
                    &mut query.offset,
                    staged.get(root).copied().unwrap_or(0),
                );
            } else {
                refuse(&query.table)?;
            }
        }
        fn arrays(
            schema: &Schema,
            staged: &BTreeMap<String, usize>,
            policied: &dyn Fn(&str) -> bool,
            refuse: &mut dyn FnMut(&str) -> Result<(), Error>,
            list: &mut [crate::query::ArraySubquery],
        ) -> Result<(), Error> {
            for array in list {
                let table = schema.stored_table(&array.table)?;
                if array.limit.is_some() || array.offset > 0 {
                    let local = array.nested_arrays.iter().all(|nested| {
                        nested.requirement == crate::query::ArraySubqueryRequirement::Optional
                    }) && !policied(table);
                    if local {
                        let n = staged.get(table).copied().unwrap_or(0);
                        widen(&mut array.limit, &mut array.offset, n);
                    } else {
                        refuse(&array.table)?;
                    }
                }
                arrays(schema, staged, policied, refuse, &mut array.nested_arrays)?;
            }
            Ok(())
        }
        arrays(
            schema,
            staged,
            &policied,
            &mut refuse,
            &mut query.array_subqueries,
        )?;
        if query == prepared.query {
            return Ok(None);
        }
        Ok(Some(prepared.with_query(query, "widened")))
    }

    /// The versions of the rows a read returns, its relations' rows
    /// included: what a serializable read set compares at commit.
    async fn read_versions(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        read: &ReadSpec,
    ) -> Result<Vec<(RowUuid, sync::Rank)>, Error> {
        let roots = self.run(prepared, identity, read).await?;
        let mut out = versions(&roots);
        // An aggregate's rows have no version of their own (each is a
        // group, at position 0): named by their values too, a group whose
        // value changed reads as another row, so the commit conflicts.
        if prepared.query.aggregate.is_some() {
            for (version, row) in out.iter_mut().zip(&roots) {
                version.1 = aggregate_read_id(row);
            }
        }
        if !prepared.query.array_subqueries.is_empty() {
            let mut run = RelationRun::new(
                self,
                prepared,
                identity,
                read,
                self.read_namespace(prepared).await?,
            );
            let nodes = self
                .nest(
                    &mut run,
                    &prepared.query.table,
                    &prepared.query.array_subqueries,
                    roots,
                )
                .await?;
            for node in &nodes {
                child_versions(node, &mut out);
            }
        }
        out.into_iter()
            .map(|(_, row, at, writer)| Ok((row, Self::read_rank(at, writer))))
            .collect()
    }

    /// A version a read returned, with its writer when pending: two
    /// writers' versions of a row can share a position. The read carries
    /// the writer of the version its cut picked, current or in history.
    /// Aggregates and history reads return only accepted versions, so a
    /// pending version without a writer should not occur; one is named by
    /// [`sync::NO_WRITER`] as a fail-safe, and its commit conflicts rather
    /// than validating against another writer's version.
    fn read_rank(at: Pos, writer: Option<Arc<[u8]>>) -> sync::Rank {
        if at.accepted() {
            return (at, None);
        }
        let writer = writer.as_deref().and_then(sync::writer_of_bytes);
        (at, Some(writer.unwrap_or(sync::NO_WRITER)))
    }

    /// A row with its array relations, read as the row was: through the
    /// read's view and cut, settled-only and members-only as it is.
    async fn node(
        &self,
        run: &mut RelationRun<'_>,
        table: &str,
        arrays: &[crate::query::ArraySubquery],
        row: CurrentRow,
    ) -> Result<ResultNode, Error> {
        let mut relations = BTreeMap::new();
        for array in arrays {
            let parent = if array.outer_column == "id" {
                Value::Uuid(row.id.0)
            } else {
                self.relation_parent(run, table, array, row.id).await?
            };
            let nodes = self.relation(run, array, &parent).await?;
            relations.insert(array.column_name.clone(), ResultRelation::Array(nodes));
        }
        Ok(ResultNode { row, relations })
    }

    /// `rows` of `table`, each with `arrays` nested: a level at a time
    /// ([`Store::nest_level`]), or row by row ([`Store::node`]) in tests
    /// that compare the two.
    async fn nest(
        &self,
        run: &mut RelationRun<'_>,
        table: &str,
        arrays: &[crate::query::ArraySubquery],
        rows: Vec<CurrentRow>,
    ) -> Result<Vec<ResultNode>, Error> {
        if run.batch && !arrays.is_empty() {
            return self.nest_level(run, table, arrays, rows).await;
        }
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(Box::pin(self.node(run, table, arrays, row)).await?);
        }
        Ok(out)
    }

    /// One level of nesting: for each relation, its parent values for all
    /// of `rows` in one statement (for a relation keyed by a column other
    /// than the parent's id) and the children of all of them in another
    /// ([`Store::relation_level`]); the children's own relations then
    /// nest the same way, one level down. Each row gets what
    /// [`Store::node`] would give it.
    async fn nest_level(
        &self,
        run: &mut RelationRun<'_>,
        table: &str,
        arrays: &[crate::query::ArraySubquery],
        rows: Vec<CurrentRow>,
    ) -> Result<Vec<ResultNode>, Error> {
        let mut relations: Vec<BTreeMap<String, ResultRelation>> =
            (0..rows.len()).map(|_| BTreeMap::new()).collect();
        for array in arrays {
            let parents = if array.outer_column == "id" {
                rows.iter().map(|row| Value::Uuid(row.id.0)).collect()
            } else {
                self.relation_parents(run, table, array, &rows).await?
            };
            let children = self.relation_level(run, array, &parents).await?;
            for (slot, nodes) in relations.iter_mut().zip(children) {
                slot.insert(array.column_name.clone(), ResultRelation::Array(nodes));
            }
        }
        Ok(rows
            .into_iter()
            .zip(relations)
            .map(|(row, relations)| ResultNode { row, relations })
            .collect())
    }

    /// [`Store::relation_parent`] of each of `rows`, read in one
    /// statement per [`BATCH_IDS`] rows.
    async fn relation_parents(
        &self,
        run: &mut RelationRun<'_>,
        table: &str,
        array: &crate::query::ArraySubquery,
        rows: &[CurrentRow],
    ) -> Result<Vec<Value>, Error> {
        let mut found: HashMap<RowUuid, Value> = HashMap::with_capacity(rows.len());
        for chunk in rows.chunks(batch_limits().0.max(1)) {
            let ids =
                crate::compile::json_ids(chunk.iter().map(|row| row.id.0.as_bytes().as_slice()));
            let (cell, _) = run
                .ctx(self)
                .compile_cells(table, &array.outer_column, ids)?;
            let mut statement = self.conn.prepare(&cell.sql, true).map_err(storage)?;
            let mut cells = statement
                .query(params_from_iter(cell.params.iter()))
                .await
                .map_err(storage)?;
            while let Some(row) = cells.next().await.map_err(storage)? {
                let id: Vec<u8> = row.get(0).map_err(storage)?;
                let id = RowUuid(
                    uuid::Uuid::from_slice(&id)
                        .map_err(|e| Error::new(ErrorCode::Storage, e.to_string()))?,
                );
                let value = cell_from_sql(
                    &cell.ty,
                    cell.tags.as_ref(),
                    row.get_ref(1).map_err(storage)?,
                    &self.chunks,
                )
                .await?
                .unwrap_or(Value::Nullable(None));
                found.entry(id).or_insert(value);
            }
        }
        Ok(rows
            .iter()
            .map(|row| found.get(&row.id).cloned().unwrap_or(Value::Nullable(None)))
            .collect())
    }

    /// The children `array` relates to each of `parents`, each with its own
    /// relations: what [`Store::relation`] returns for each, read with one
    /// statement for all distinct parent values (per [`BATCH_BYTES`] of
    /// them, as bound). A parent that binds as SQL `NULL` (or not at all,
    /// NaN) has no children, as `= NULL` matches no row. These are read
    /// with one statement per distinct value instead: a value too large to
    /// share a bound list (over [`BATCH_BYTES`] encoded), and for the whole
    /// level, parents with no exact shared JSON form (reals, text that is
    /// not UTF-8, blobs mixed with other values), of mixed shapes, or
    /// children too wide to batch (see
    /// [`crate::compile::Ctx::compile_children_batch`]). Either way the
    /// children of the whole level then nest together, so the level below
    /// batches again.
    async fn relation_level(
        &self,
        run: &mut RelationRun<'_>,
        array: &crate::query::ArraySubquery,
        parents: &[Value],
    ) -> Result<Vec<Vec<ResultNode>>, Error> {
        let mut index: HashMap<(bool, ParentKey), usize> = HashMap::new();
        // Each distinct bound value (per shape), and a parent that binds it.
        let mut values: Vec<(Sql, &Value)> = Vec::new();
        let mut of_parent: Vec<Option<usize>> = Vec::with_capacity(parents.len());
        let mut shape = None;
        let mut blobs = None;
        let mut batchable = true;
        for parent in parents {
            let elements = crate::compile::is_ref_array(parent);
            match crate::values::to_sql(parent)? {
                None | Some(Sql::Null) => of_parent.push(None),
                Some(sql) => {
                    batchable &= *shape.get_or_insert(elements) == elements;
                    // A bound list holds blobs or other values, not both.
                    let blob = matches!(sql, Sql::Blob(_));
                    batchable &= *blobs.get_or_insert(blob) == blob;
                    let next = values.len();
                    let at = *index.entry((elements, ParentKey::of(&sql))).or_insert(next);
                    if at == next {
                        values.push((sql, parent));
                    }
                    of_parent.push(Some(at));
                }
            }
        }
        let elements = shape.unwrap_or(false);
        let blobs = blobs.unwrap_or(false);
        let (_, max_bytes) = batch_limits();
        // Chunks of distinct values, each bound as one list of at most
        // `max_bytes` (as encoded); values alone over it read by themselves.
        let mut chunks: Vec<Vec<usize>> = Vec::new();
        let mut alone: Vec<usize> = Vec::new();
        if batchable {
            let mut chunk = Vec::new();
            let mut bytes = 2;
            for (at, (value, _)) in values.iter().enumerate() {
                let Some(size) = json_item_len(value) else {
                    batchable = false;
                    break;
                };
                if size + 3 > max_bytes {
                    alone.push(at);
                    continue;
                }
                if !chunk.is_empty() && bytes + size + 1 > max_bytes {
                    chunks.push(std::mem::take(&mut chunk));
                    bytes = 2;
                }
                chunk.push(at);
                bytes += size + 1;
            }
            if !chunk.is_empty() {
                chunks.push(chunk);
            }
        }
        // The level's children, and for each the value it belongs to.
        let mut rows = Vec::new();
        let mut keys = Vec::new();
        for (n, chunk) in chunks.iter().enumerate() {
            if !batchable {
                break;
            }
            let list: Vec<&Sql> = chunk.iter().map(|at| &values[*at].0).collect();
            let Some((_, list)) = crate::compile::json_list(&list, "?") else {
                batchable = false;
                break;
            };
            let Some((compiled, _)) = self.children_batch(run, array, elements, list, blobs)?
            else {
                // The children's width does not depend on the chunk.
                debug_assert_eq!(n, 0);
                batchable = false;
                break;
            };
            let mut local = Vec::new();
            rows.extend(
                self.execute_keyed(&compiled, &array.table, Some(&mut local))
                    .await?,
            );
            for key in local {
                let at = usize::try_from(key)
                    .ok()
                    .and_then(|key| chunk.get(key))
                    .ok_or_else(|| Error::new(ErrorCode::Storage, "batched relation parent key"))?;
                keys.push(*at);
            }
        }
        if !batchable {
            rows.clear();
            keys.clear();
            alone = (0..values.len()).collect();
        }
        for at in alone {
            let children = self.relation_rows(run, array, values[at].1).await?;
            keys.extend(std::iter::repeat_n(at, children.len()));
            rows.extend(children);
        }
        // The levels below this one are on its path.
        run.path.push(array.column_name.clone());
        let nodes = Box::pin(self.nest(run, &array.table, &array.nested_arrays, rows)).await;
        run.path.pop();
        let nodes = nodes?;
        let mut groups: Vec<Vec<ResultNode>> = (0..values.len()).map(|_| Vec::new()).collect();
        for (at, node) in keys.into_iter().zip(nodes) {
            groups[at].push(node);
        }
        // A value shared by several parents gives each a copy; its last
        // parent takes the original.
        let mut uses = vec![0usize; values.len()];
        for at in of_parent.iter().flatten() {
            uses[*at] += 1;
        }
        Ok(of_parent
            .into_iter()
            .map(|at| match at {
                None => Vec::new(),
                Some(at) => {
                    uses[at] -= 1;
                    if uses[at] == 0 {
                        std::mem::take(&mut groups[at])
                    } else {
                        groups[at].clone()
                    }
                }
            })
            .collect())
    }

    /// The batched children statement of `array` for the parents' JSON
    /// `list` ([`Ctx::compile_children_batch`]): a live result's kept one
    /// with `list` bound in, else compiled (and kept, for a live result).
    fn children_batch(
        &self,
        run: &mut RelationRun<'_>,
        array: &crate::query::ArraySubquery,
        elements: bool,
        list: Sql,
        blobs: bool,
    ) -> Result<Option<(Compiled, usize)>, Error> {
        if run.kept.is_none() {
            return run
                .ctx(self)
                .compile_children_batch(array, elements, list, blobs);
        }
        let mut path = run.path.join("\u{1f}");
        path.push('\u{1f}');
        path.push_str(&array.column_name);
        let key = (path, elements, blobs);
        let kept = run
            .kept
            .as_ref()
            .and_then(|plans| plans.by.get(&key).cloned());
        let Some(kept) = kept else {
            let fresh = run
                .ctx(self)
                .compile_children_batch(array, elements, list, blobs)?;
            if let Some(plans) = run.kept.as_mut() {
                plans.by.insert(key, fresh.clone());
            }
            return Ok(fresh);
        };
        if let Some(plans) = run.kept.as_mut() {
            plans.hits += 1;
            self.fan.borrow().stats.borrow_mut().kept_plans += 1;
        }
        let kept = kept.map(|(mut compiled, at)| {
            compiled.params[at] = list.clone();
            (compiled, at)
        });
        if plan_oracle() {
            let fresh = run
                .ctx(self)
                .compile_children_batch(array, elements, list, blobs)?;
            let same = match (&kept, &fresh) {
                (None, None) => true,
                (Some((a, i)), Some((b, j))) => i == j && same_compiled(a, b),
                _ => false,
            };
            assert!(
                same,
                "a kept relation statement differs from a fresh one: {}",
                key.0.replace('\u{1f}', ".")
            );
        }
        Ok(kept)
    }

    /// The value of row `id` that `array` correlates its children with
    /// (`array.outer_column`), read through the run's view and cut.
    async fn relation_parent(
        &self,
        run: &mut RelationRun<'_>,
        table: &str,
        array: &crate::query::ArraySubquery,
        id: RowUuid,
    ) -> Result<Value, Error> {
        let cell = run.ctx(self).compile_cell(table, &array.outer_column, id)?;
        let value: Option<Sql> = self
            .conn
            .cached_row(&cell.sql, params_from_iter(cell.params.iter()), |r| {
                r.get(0)
            })
            .await
            .optional()
            .map_err(storage)?;
        Ok(match value {
            Some(value) => {
                cell_from_sql(&cell.ty, cell.tags.as_ref(), value.as_ref(), &self.chunks)
                    .await?
                    .unwrap_or(Value::Nullable(None))
            }
            None => Value::Nullable(None),
        })
    }

    /// The children `array` relates to `parent`, each with its own
    /// relations (nested by [`Store::nest`], so a level below reads in
    /// one statement where it can).
    async fn relation(
        &self,
        run: &mut RelationRun<'_>,
        array: &crate::query::ArraySubquery,
        parent: &Value,
    ) -> Result<Vec<ResultNode>, Error> {
        let children = self.relation_rows(run, array, parent).await?;
        // The levels below this one are on its path.
        run.path.push(array.column_name.clone());
        let nodes = Box::pin(self.nest(run, &array.table, &array.nested_arrays, children)).await;
        run.path.pop();
        nodes
    }

    /// The rows `array` relates to `parent`, without their relations, in
    /// one statement for this parent. Only the parent's own parameter
    /// differs between parents of one shape (a scalar, or an array of
    /// references), so the run compiles it once per relation and shape.
    async fn relation_rows(
        &self,
        run: &mut RelationRun<'_>,
        array: &crate::query::ArraySubquery,
        parent: &Value,
    ) -> Result<Vec<CurrentRow>, Error> {
        let key = (
            array as *const crate::query::ArraySubquery,
            crate::compile::is_ref_array(parent),
        );
        let bound = crate::values::to_sql(parent)?;
        let compiled = match run.sql.get(&key).zip(bound) {
            Some(((cached, at), bound)) => {
                let mut compiled = cached.clone();
                compiled.params[*at] = bound;
                compiled
            }
            None => {
                let (compiled, at) = run.ctx(self).compile_children(array, parent)?;
                if let Some(at) = at {
                    run.sql.insert(key, (compiled.clone(), at));
                }
                compiled
            }
        };
        self.execute(&compiled, &array.table).await
    }

    // ---- write primitives ---------------------------------------------

    /// Where this store's own commit `seq` writes its versions: the
    /// authority's seq, or pending at the commit's HLC on a replica.
    fn own_pos(&self, seq: u64) -> Pos {
        if self.me.get() == sync::ACCEPTED {
            Pos::at(seq)
        } else {
            Pos::pending(self.commit_hlc(seq))
        }
    }

    /// Own commit `seq`'s version: its position and, pending, its writer.
    fn own_rank(&self, seq: u64) -> sync::Rank {
        let at = self.own_pos(seq);
        if at.accepted() {
            return (at, None);
        }
        let writer = match self.own_order.borrow().get(&seq) {
            Some(&(_, node, tx)) => (node, tx),
            None => (*self.identity.node.as_bytes(), seq),
        };
        (at, Some(writer))
    }

    async fn existing(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<(Pos, bool)>, Error> {
        Ok(self
            .existing_state(table, row, key)
            .await?
            .map(|(seq, deleted, _)| (seq, deleted)))
    }

    /// [`Store::existing`] with whether the row is erased: its current
    /// version is an erasure's tombstone. One read of the row answers both.
    async fn existing_state(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<Option<(Pos, bool, bool)>, Error> {
        let sql = format!(
            "SELECT _clock, _state FROM {} WHERE id = ?1 AND _branch = ?2",
            quote(table)
        );
        match self
            .conn
            .cached_row(
                &sql,
                crate::storage::params![row.0.as_bytes().to_vec(), key],
                |r| Ok((Pos::from_t(r.get(0)?), r.get::<_, i64>(1)?)),
            )
            .await
        {
            Ok((seq, state)) => Ok(Some((
                seq,
                state & STATE_DELETED != 0,
                state & STATE_PURGED != 0,
            ))),
            Err(crate::storage::SqlError::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(storage(error)),
        }
    }

    /// [`Store::existing`] as of `cut` (the current row when `None`): the
    /// newest version the cut sees, current or superseded.
    async fn existing_at(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        cut: Option<&Cut>,
    ) -> Result<Option<(Pos, bool)>, Error> {
        let current = self.existing(table, row, key).await?;
        let Some(cut) = cut else {
            return Ok(current);
        };
        if let Some((seq, _)) = current
            && cut.sees(self.current_rank(table, row, key, seq).await?)
        {
            return Ok(current);
        }
        let Some((version, w)) = self.version_at(table, row, key, cut).await? else {
            return Ok(None);
        };
        let sql = format!(
            "SELECT (_state & {STATE_DELETED}) <> 0 FROM {} WHERE id = ?1 AND _branch = ?2 \
             AND _clock = ?3 AND _writer = ?4",
            quote(&format!("{table}__h"))
        );
        let deleted: i64 = self
            .conn
            .cached_row(
                &sql,
                crate::storage::params![row.0.as_bytes().to_vec(), key, version.t(), w],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        Ok(Some((version, deleted != 0)))
    }

    /// A row's current version at `at` as a cut names it: with its writer,
    /// when pending.
    async fn current_rank(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        at: Pos,
    ) -> Result<sync::Rank, Error> {
        if at.accepted() {
            return Ok((at, None));
        }
        Ok((
            at,
            sync::writer_of_bytes(&self.current_writer(table, row, key, at).await?),
        ))
    }

    /// The newest superseded version of a row that `cut` sees: its
    /// position and writer (`_writer`).
    async fn version_at(
        &self,
        table: &str,
        row: RowUuid,
        key: &[u8],
        cut: &Cut,
    ) -> Result<Option<(Pos, Vec<u8>)>, Error> {
        let sql = version_at_sql(table, !cut.extra.is_empty());
        let row = row.0.as_bytes().to_vec();
        let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
        let found = |r: &crate::storage::Row<'_, Driver>| Ok((Pos::from_t(r.get(0)?), r.get(1)?));
        let version = if cut.extra.is_empty() {
            statement
                .query_row(crate::storage::params![row, key, cut.seq.t()], found)
                .await
        } else {
            let named = crate::compile::NamedVersions::of(&cut.extra);
            let params =
                crate::storage::params![row, key, cut.seq.t(), named.accepted, named.pending];
            statement.query_row(params, found).await
        };
        version.optional().map_err(storage)
    }

    /// Resolve which stored row a patch-style write addresses.
    async fn locate(&self, table: &Table, row: RowUuid, target: &Target) -> Result<Located, Error> {
        let at = async |key: Vec<u8>, cells: BTreeMap<String, Value>| -> Result<Located, Error> {
            Ok(match self.existing_state(&table.stored, row, &key).await? {
                Some((seq, deleted, purged)) => Located::Row {
                    key,
                    seq,
                    deleted,
                    purged,
                },
                None => {
                    self.refuse_withheld(table, row, &key).await?;
                    Located::Absent { cells }
                }
            })
        };
        match target {
            Target::Root if table.branch_by.is_empty() => at(Vec::new(), BTreeMap::new()).await,
            Target::Root => {
                let sql = format!("SELECT _branch FROM {} WHERE id = ?1", quote(&table.stored));
                let mut statement = self.conn.prepare(&sql, true).map_err(storage)?;
                let keys: Vec<Vec<u8>> = statement
                    .query_map([row.0.as_bytes().to_vec()], |r| r.get(0))
                    .await
                    .map_err(storage)?
                    .collect::<_>()
                    .await
                    .map_err(storage)?;
                match keys.as_slice() {
                    [key] => at(key.clone(), BTreeMap::new()).await,
                    [] => Ok(Located::Absent {
                        cells: BTreeMap::new(),
                    }),
                    _ => Err(rejected(format!(
                        "row {row:?} exists on several branches of `{}`; name a branch target",
                        table.name
                    ))),
                }
            }
            Target::Exact(selector) => {
                at(
                    table.selector_key(selector)?,
                    table.selector_cells(selector)?,
                )
                .await
            }
            Target::View { head, base, at } => {
                let head_key = table.selector_key(head)?;
                let head_cells = if table.branch_by.is_empty() {
                    BTreeMap::new()
                } else {
                    table.selector_cells(head)?
                };
                if let Some((seq, deleted, purged)) =
                    self.existing_state(&table.stored, row, &head_key).await?
                {
                    return Ok(Located::Row {
                        key: head_key,
                        seq,
                        deleted,
                        purged,
                    });
                }
                self.refuse_withheld(table, row, &head_key).await?;
                if let Some(base) = base {
                    let base_key = table.selector_key(base)?;
                    if base_key != head_key
                        && let Some((_, false)) = self
                            .existing_at(&table.stored, row, &base_key, at.as_ref())
                            .await?
                    {
                        return Ok(Located::Inherited {
                            from: base_key,
                            to: head_key,
                            head_cells,
                            at: at.clone(),
                        });
                    }
                }
                Ok(Located::Absent { cells: head_cells })
            }
        }
    }

    /// A write to a version this replica may not read (a branch view hides
    /// the row, SPEC 8.4) is refused: it would land over a version nobody
    /// here can see.
    async fn refuse_withheld(&self, table: &Table, row: RowUuid, key: &[u8]) -> Result<(), Error> {
        if self.is_withheld(&table.stored, row, key).await? {
            return Err(rejected(format!(
                "row {} of `{}` is hidden here: its version on this branch is not readable",
                row.0, table.name
            )));
        }
        Ok(())
    }

    /// Evaluate a policy SQL boolean against one stored row.
    /// Run a policy check statement, as [`crate::values::CachedRow`] does,
    /// counting its work for tests ([`take_check_vm_steps_for_test`]).
    async fn check_row<T>(
        &self,
        sql: &str,
        params: &[Sql],
        f: impl FnOnce(&crate::storage::Row<'_, Driver>) -> crate::storage::SqlResult<T>,
    ) -> crate::storage::SqlResult<T> {
        let mut statement = self.conn.prepare(sql, true)?;
        let value = statement
            .query_row(params_from_iter(params.iter()), f)
            .await;
        #[cfg(any(test, feature = "testing"))]
        {
            let steps = statement.reset_status(crate::storage::StatementStatus::VmStep) as u64;
            CHECK_VM_STEPS.with(|cell| cell.set(cell.get() + steps));
        }
        value
    }

    /// [`Store::check_row`] for a statement of any number of rows.
    async fn check_rows<T>(
        &self,
        sql: &str,
        params: &[Sql],
        mut f: impl FnMut(&crate::storage::Row<'_, Driver>) -> crate::storage::SqlResult<T>,
    ) -> crate::storage::SqlResult<Vec<T>> {
        let mut statement = self.conn.prepare(sql, true)?;
        let mut out = Vec::new();
        {
            let mut rows = statement.query(params_from_iter(params.iter())).await?;
            while let Some(row) = rows.next().await? {
                out.push(f(&row)?);
            }
        }
        #[cfg(any(test, feature = "testing"))]
        {
            let steps = statement.reset_status(crate::storage::StatementStatus::VmStep) as u64;
            CHECK_VM_STEPS.with(|cell| cell.set(cell.get() + steps));
        }
        Ok(out)
    }

    async fn holds(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<bool, Error> {
        self.holds_at(active_schema, table, row, key, None, policy)
            .await
    }

    /// [`Store::holds`] with the policy's other rows read as of `cut`; the
    /// row under check is always its current version.
    async fn holds_at(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        cut: Option<Cut>,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<bool, Error> {
        self.holds_counting(active_schema, table, row, key, cut, policy)
            .await
            .map(|(holds, _)| holds)
    }

    /// [`Store::holds_at`], also returning what of a write check's overlay
    /// the check read.
    async fn holds_counting(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        cut: Option<Cut>,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<(bool, OverlayRead), Error> {
        let (sql, params, read) = self
            .policy_check_in(active_schema, table, row, key, cut, policy)
            .await?;
        let value: i64 = self
            .check_row(&sql, &params, |r| r.get(0))
            .await
            .map_err(storage)?;
        Ok((value != 0, read))
    }

    /// The statement [`Store::holds_at`] runs: the policy SQL boolean for
    /// one stored row, its parameters, and what of the cut's overlay it
    /// reads.
    async fn policy_check_in(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        cut: Option<Cut>,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<(String, Vec<Sql>, OverlayRead), Error> {
        let namespace = self.identity_namespace(schema.policy_schema()).await?;
        let (condition, mut params, read) =
            self.policy_condition_in(schema, namespace, cut, policy)?;
        let sql = policy_check_sql(table, &condition, params.len());
        params.push(Sql::Blob(row.0.as_bytes().to_vec()));
        params.push(Sql::Blob(key.to_vec()));
        Ok((sql, params, read))
    }

    /// A policy compiled in `schema` as an SQL boolean over the row `a`,
    /// with its parameters (none for the row and branch yet) and what of
    /// the cut's overlay it reads.
    fn policy_condition_in(
        &self,
        schema: &Schema,
        namespace: Option<[u8; 16]>,
        cut: Option<Cut>,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<(String, Vec<Sql>, OverlayRead), Error> {
        let binding = BTreeMap::new();
        let claims = Session::default();
        let mut ctx = Ctx::new(schema, None, &claims, &binding)
            .with_cut(cut, false)
            .with_namespace(namespace);
        let condition = policy(&mut ctx)?;
        let read = OverlayRead {
            rows: ctx.overlaid_rows,
            tables: std::mem::take(&mut ctx.overlay_tables),
        };
        Ok((condition, ctx.params, read))
    }

    /// SQLite's plan for the INSERT check a unit ending now would run on
    /// `row` (SPEC 7): its policy reads committed state, overlaid with the
    /// unit's rows `overlay` names.
    async fn explain_write_check(
        &self,
        active_schema: &Rc<Schema>,
        table: &str,
        row: RowUuid,
        author: &Principal,
        overlay: CutOverlay,
    ) -> Result<String, Error> {
        let table = active_schema.table(table)?;
        let own = self.own_rank(self.seq.get() + 1);
        let cut = Cut {
            kind: CutKind::Snapshot,
            unsettled: false,
            seq: self.own_pos(self.seq.get()),
            own,
            extra: Vec::new(),
            overlay: Some(overlay),
            inserted: Arc::default(),
        };
        let session = self.session_of(author);
        let (sql, params, _) = self
            .policy_check_in(active_schema, table, row, &[], Some(cut), |ctx| {
                ctx.operation_policy(table, Operation::Insert, "a", &session)
            })
            .await?;
        let mut statement = self
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"), false)
            .map_err(storage)?;
        let mut rows = statement
            .query_map(params_from_iter(params.iter()), |r| r.get::<_, String>(3))
            .await
            .map_err(storage)?;
        let mut plan = Vec::new();
        while let Some(row) = rows.next().await {
            plan.push(row.map_err(storage)?);
        }
        Ok(plan.join(" | "))
    }

    /// Whether `author` passes `table`'s history rule (SPEC 7.6) for the
    /// superseded version of `row` at `at`: the rule `history.<table>`
    /// reads compile, on the current row (`a`) and that version in the
    /// table's `__h` (`v`). No such version here fails closed.
    pub(crate) async fn check_history_rule(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        at: sync::Pos,
        author: AuthorSubject,
    ) -> Result<bool, Error> {
        let session = self.session(author);
        let binding = BTreeMap::new();
        let claims = Session::default();
        let mut ctx = Ctx::new(schema, None, &claims, &binding)
            .with_cut(None, false)
            .with_namespace(self.identity_namespace(schema.policy_schema()).await?);
        let condition = ctx.history_policy(table, "a", "v", &session)?;
        let source = ctx.source(table)?;
        let mut params = ctx.params;
        params.push(Sql::Blob(row.0.as_bytes().to_vec()));
        params.push(Sql::Blob(key.to_vec()));
        params.push(Sql::Integer(at.t()));
        let n = params.len();
        let sql = format!(
            "SELECT COALESCE({condition}, 0) FROM {source} AS a JOIN {} AS v \
             ON v.id = a.id AND v._branch = a._branch \
             WHERE a.id = ?{} AND a._branch = ?{} AND v._clock = ?{n}",
            quote(&format!("{}__h", table.stored)),
            n - 2,
            n - 1,
        );
        let value: Option<i64> = self
            .conn
            .cached_row(&sql, params_from_iter(params.iter()), |r| r.get(0))
            .await
            .optional()
            .map_err(storage)?;
        Ok(value.is_some_and(|value| value != 0))
    }

    /// [`Store::holds`] for `row` as of `cut`: the row under check and
    /// the policy's other rows are each read as of `cut` (as they stand,
    /// without one).
    async fn holds_as_of(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        cut: Option<Cut>,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<bool, Error> {
        let binding = BTreeMap::new();
        let claims = Session::default();
        let mut ctx = Ctx::new(schema, None, &claims, &binding)
            .with_cut(cut, false)
            .with_namespace(self.identity_namespace(schema.policy_schema()).await?);
        let condition = policy(&mut ctx)?;
        let source = ctx.source(table)?;
        let mut params = ctx.params;
        params.push(Sql::Blob(row.0.as_bytes().to_vec()));
        params.push(Sql::Blob(key.to_vec()));
        let sql = format!(
            "SELECT COALESCE({condition}, 0) FROM {source} AS a WHERE a.id = ?{} AND a._branch = ?{}",
            params.len() - 1,
            params.len()
        );
        let value: Option<i64> = self
            .check_row(&sql, &params, |r| r.get(0))
            .await
            .optional()
            .map_err(storage)?;
        Ok(value.is_some_and(|value| value != 0))
    }

    /// Whether `author` may `operation` the version of `row` at `at`, by
    /// `schema`'s policies (`table` is `schema`'s).
    #[allow(clippy::too_many_arguments)]
    async fn check_version(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        at: sync::Rank,
        author: &Principal,
        operation: Operation,
    ) -> Result<bool, Error> {
        let session = self.session_of(author);
        // A pending version by its writer: another writer's can share its
        // position.
        let cut = match at.1.filter(|_| !at.0.accepted()) {
            Some(_) => Cut {
                seq: Pos::from_t(at.0.t() - 1),
                own: at,
                ..Cut::default()
            },
            None => Cut::at(at.0),
        };
        self.holds_as_of(schema, table, row, key, Some(cut), |ctx| {
            ctx.operation_policy(table, operation, "a", &session)
        })
        .await
    }

    async fn check(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        operation: Operation,
    ) -> Result<bool, Error> {
        self.check_in(active_schema, table, row, key, author, operation)
            .await
    }

    /// [`Store::check`] by `schema`'s policies (`table` is `schema`'s).
    ///
    /// The statement is a function of the schema, the table, the operation,
    /// the confirmed namespace, the author and claims, and the current enum tags;
    /// only the row and branch parameters differ per call. So it is kept
    /// ([`CheckPlans`]) and compiled again only when one of those changed.
    async fn check_in(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        operation: Operation,
    ) -> Result<bool, Error> {
        self.check_in_planned(schema, table, row, key, author, operation, false)
            .await
    }

    /// [`Store::check_in`] for a row the caller has just read from this
    /// store's stored table, at this branch key, with nothing written since:
    /// a policy that compiles to the constant `1` passes it without running
    /// a statement. For a row that is not there the statement would fail
    /// (it reads no row), so the caller must have read it.
    async fn check_in_existing(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        operation: Operation,
    ) -> Result<bool, Error> {
        self.check_in_planned(schema, table, row, key, author, operation, true)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_in_planned(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        operation: Operation,
        existing: bool,
    ) -> Result<bool, Error> {
        let namespace = self.identity_namespace(schema.policy_schema()).await?;
        let plan_key =
            self.check_plans
                .borrow()
                .key(schema, table, operation, author.author, namespace);
        let plan = {
            let claims = self.claims_of(author);
            let claims = claims.as_ref();
            let epoch = crate::values::tag_epoch();
            let kept = self.check_plans.borrow().get(&plan_key, claims, epoch);
            match kept {
                Some(plan) => plan,
                None => {
                    let session = self.session_of(author);
                    let (condition, params, _) =
                        self.policy_condition_in(schema, namespace, None, |ctx| {
                            ctx.operation_policy(table, operation, "a", &session)
                        })?;
                    let plan = Rc::new(CheckPlan {
                        claims: claims.cloned(),
                        epoch,
                        sql: policy_check_sql(table, &condition, params.len()),
                        constant: condition == "1" && params.is_empty(),
                        params,
                    });
                    self.check_plans.borrow_mut().put(plan_key, plan.clone());
                    plan
                }
            }
        };
        if existing && plan.constant {
            debug_assert!(
                self.row_at(table, row, key).await?,
                "check_in_existing on a row {row:?} of {} that is not there",
                table.stored
            );
            return Ok(true);
        }
        let mut params = plan.params.clone();
        params.push(Sql::Blob(row.0.as_bytes().to_vec()));
        params.push(Sql::Blob(key.to_vec()));
        let value: i64 = self
            .check_row(&plan.sql, &params, |r| r.get(0))
            .await
            .map_err(storage)?;
        Ok(value != 0)
    }

    /// Whether stored table `table` holds `row` at branch key `key`.
    async fn row_at(&self, table: &Table, row: RowUuid, key: &[u8]) -> Result<bool, Error> {
        (async {
            let mut statement = self.conn.prepare(
                &format!(
                    "SELECT 1 FROM {} WHERE id = ?1 AND _branch = ?2",
                    quote(&table.stored)
                ),
                true,
            )?;
            {
                statement
                    .query_row(
                        crate::storage::params![row.0.as_bytes().as_slice(), key],
                        |_| Ok(()),
                    )
                    .await
                    .optional()
            }
        })
        .await
        .map(|found| found.is_some())
        .map_err(storage)
    }

    /// Drop the kept policy checks (the schema changed).
    fn clear_check_plans(&self) {
        self.check_plans.borrow_mut().clear();
    }

    /// [`Store::check_in`] compiled afresh, as before plans were kept: the
    /// oracle the kept plans are tested against.
    #[cfg(any(test, feature = "testing"))]
    async fn check_in_fresh(
        &self,
        schema: &Schema,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        operation: Operation,
    ) -> Result<bool, Error> {
        let session = self.session_of(author);
        let (sql, params, _) = self
            .policy_check_in(schema, table, row, key, None, |ctx| {
                ctx.operation_policy(table, operation, "a", &session)
            })
            .await?;
        let value: i64 = self
            .conn
            .cached_row(&sql, params_from_iter(params.iter()), |r| r.get(0))
            .await
            .map_err(storage)?;
        Ok(value != 0)
    }

    /// Check a write's own policy as SPEC 7 has it: on committed state
    /// overlaid with the unit's grounded rows. Inside a unit
    /// ([`Store::defer_checks`]) the check waits for the unit's end;
    /// alone, nothing else is grounded and it runs now.
    #[allow(clippy::too_many_arguments)]
    async fn write_check(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        check: WriteCheck,
        seq: u64,
    ) -> Result<(), Error> {
        let deferred = DeferredCheck {
            schema: active_schema.clone(),
            table: table.name.clone(),
            row,
            key: key.to_vec(),
            author: author.clone(),
            check,
            replaces: false,
        };
        if let Some(pending) = self.deferred.borrow_mut().as_mut() {
            // A row's first write decides which policy its unit's end state
            // must pass.
            if !pending
                .iter()
                .any(|p| p.table == deferred.table && p.row == row && p.key == deferred.key)
            {
                pending.push(deferred);
            }
            return Ok(());
        }
        self.ground(vec![deferred], seq).await
    }

    /// Start a unit: write checks wait for [`Store::finish_checks`].
    fn defer_checks(&self) {
        *self.deferred.borrow_mut() = Some(Vec::new());
        self.unit_shape.set((0, false));
        self.trusted_rows.borrow_mut().clear();
        self.unit_inserts.borrow_mut().clear();
        self.unit_deletes.borrow_mut().clear();
    }

    /// Note a unit's fresh insert of `row` on branch `key` (see
    /// [`Store::unit_inserts`]). A write outside a unit is a single write:
    /// it has none.
    fn note_unit_insert(&self, table: &Table, row: RowUuid, key: &[u8]) {
        if self.deferred.borrow().is_some() {
            self.unit_inserts
                .borrow_mut()
                .entry(table.stored.clone())
                .or_default()
                .insert((*row.0.as_bytes(), key.to_vec()));
        }
    }

    /// Note a unit's write that no policy checks, so its row grounds the
    /// unit's checked writes from the first round on.
    fn note_trusted(&self, table: &Table, row: RowUuid) {
        if self.deferred.borrow().is_some() {
            self.trusted_rows
                .borrow_mut()
                .entry(table.stored.clone())
                .or_default()
                .insert(*row.0.as_bytes());
        }
    }

    /// Start applying a unit, or replaying a staging overlay: no head row
    /// another unit copied is this one's ([`Store::inherited_heads`]).
    fn start_unit_heads(&self) {
        self.inherited_heads.borrow_mut().clear();
    }

    /// Drop a unit's pending checks (it rolled back).
    fn abandon_checks(&self) {
        *self.deferred.borrow_mut() = None;
        self.unit_shape.set((0, false));
        self.trusted_rows.borrow_mut().clear();
        self.unit_inserts.borrow_mut().clear();
        self.unit_deletes.borrow_mut().clear();
    }

    /// End a unit written at `seq`: ground its writes (SPEC 7). The first
    /// round checks every write on committed state alone; a write that
    /// passes is grounded, and from the next round on its row shows its
    /// end state to the others. A write that never passes rejects the
    /// unit. A row the unit leaves deleted has no end state to check.
    /// Once every write is grounded, a write whose pass the rest of the
    /// unit could have taken away is checked again against the unit's
    /// whole post-state (see [`Store::post_state_pass`]).
    async fn finish_checks(&self, seq: u64) -> Result<(), Error> {
        self.finish_checks_after(seq, Arc::default(), Arc::default())
            .await
    }

    /// [`Store::finish_checks`] for a unit that continues writes already
    /// grounded: `grounded` (stored table to rows) shows its end state to
    /// the unit's checks from the first round on, and `inserted` are those
    /// writes' fresh inserts.
    async fn finish_checks_after(
        &self,
        seq: u64,
        grounded: Arc<GroundedRows>,
        inserted: Arc<InsertedRows>,
    ) -> Result<(), Error> {
        // A resolution is its commit's only write (E2EE R20).
        self.resolution_alone()?;
        let pending = self.deferred.borrow_mut().take().unwrap_or_default();
        let trusted = std::mem::take(&mut *self.trusted_rows.borrow_mut());
        // Nothing to ground: writes no policy checks (a backend's own, a
        // replica's) leave only trusted rows, and merging those into the
        // set a staged write shares with its batch would copy that set on
        // every stage.
        if pending.is_empty() {
            return Ok(());
        }
        // The unit's own fresh inserts go beside the batch's, not into
        // them: merging would copy the set the batch shares on every stage.
        let inserted = Arc::new(UnitInserts {
            staged: Some(inserted),
            own: self.unit_inserts.borrow().clone(),
        });
        let mut grounded = grounded;
        #[cfg(any(test, feature = "testing"))]
        if !trusted.is_empty() && Arc::strong_count(&grounded) > 1 {
            self.evidence_copies.set(self.evidence_copies.get() + 1);
        }
        for (table, rows) in trusted {
            Arc::make_mut(&mut grounded)
                .entry(table)
                .or_default()
                .extend(rows);
        }
        self.ground_after(pending, seq, grounded, inserted).await
    }

    /// `set`, a fresh-insert set a staged write's check may share with its
    /// batch, for a change: a shared set is copied, which tests of staging
    /// cost count ([`Db::inserted_copies_for_test`]).
    fn inserted_mut<'a>(&self, set: &'a mut Arc<InsertedRows>) -> &'a mut InsertedRows {
        #[cfg(any(test, feature = "testing"))]
        if Arc::strong_count(set) > 1 {
            self.inserted_copies.set(self.inserted_copies.get() + 1);
        }
        Arc::make_mut(set)
    }

    async fn ground(&self, pending: Vec<DeferredCheck>, seq: u64) -> Result<(), Error> {
        self.ground_after(pending, seq, Arc::default(), Arc::default())
            .await
    }

    async fn ground_after(
        &self,
        mut pending: Vec<DeferredCheck>,
        seq: u64,
        mut grounded: Arc<GroundedRows>,
        inserted: Arc<UnitInserts>,
    ) -> Result<(), Error> {
        // Each check runs under the schema its write was staged with.
        let mut live = Vec::with_capacity(pending.len());
        let several = pending.len() > 1;
        for mut check in pending.drain(..) {
            let table = check.schema.table(&check.table)?;
            if !self
                .is_deleted_version(table, check.row, &check.key)
                .await?
            {
                // Only a unit of several writes has a post-state pass.
                check.replaces = several
                    && (matches!(check.check, WriteCheck::WithCheck { .. })
                        || self
                            .was_live_before(table, check.row, &check.key, seq)
                            .await?);
                live.push(check);
            }
        }
        let mut pending = live;
        // Each write with the round it passed in and the tables its policy
        // reads through the overlay.
        let mut rounds: Vec<(DeferredCheck, usize, BTreeSet<String>)> =
            Vec::with_capacity(pending.len());
        let mut round = 0;
        let mut evidence = EvidenceBudget::default();
        loop {
            let cut = Cut {
                kind: CutKind::Snapshot,
                unsettled: false,
                seq: self.own_pos(seq.saturating_sub(1)),
                own: self.own_rank(seq),
                extra: Vec::new(),
                overlay: Some(CutOverlay::Grounded(grounded.clone())),
                inserted: inserted.clone(),
            };
            let mut passed = Vec::new();
            let mut failed = Vec::new();
            for check in pending {
                let schema = check.schema.clone();
                let (holds, tables) = self
                    .write_check_holds(&schema, &check, cut.clone(), &mut evidence)
                    .await?;
                if holds {
                    passed.push((check, tables));
                } else {
                    failed.push(check);
                }
            }
            if !failed.is_empty() && passed.is_empty() {
                return Err(write_check_denied(&failed[0]));
            }
            drop(cut);
            // Only a further round reads what this one grounded.
            if failed.is_empty() {
                rounds.extend(
                    passed
                        .into_iter()
                        .map(|(check, tables)| (check, round, tables)),
                );
                break;
            }
            for (check, tables) in passed {
                let stored = check.schema.table(&check.table)?.stored.clone();
                Arc::make_mut(&mut grounded)
                    .entry(stored)
                    .or_default()
                    .insert(*check.row.0.as_bytes());
                rounds.push((check, round, tables));
            }
            pending = failed;
            round += 1;
        }
        self.post_state_pass(rounds, seq, &inserted, &mut evidence)
            .await
    }

    /// Check `check`'s policy on the rows `cut` shows. Also returns the
    /// stored tables the policy read through the cut's overlay.
    async fn write_check_holds(
        &self,
        schema: &Rc<Schema>,
        check: &DeferredCheck,
        cut: Cut,
        evidence: &mut EvidenceBudget,
    ) -> Result<(bool, BTreeSet<String>), Error> {
        let table = schema.table(&check.table)?;
        let session = self.session_of(&check.author);
        let (holds, read) = self
            .holds_counting(
                schema,
                table,
                check.row,
                &check.key,
                Some(cut.clone()),
                |ctx| {
                    match check.check {
                        WriteCheck::Insert => {
                            ctx.operation_policy(table, Operation::Insert, "a", &session)
                        }
                        WriteCheck::Restore => {
                            ctx.operation_policy(table, Operation::Update, "a", &session)
                        }
                        // Without a WITH CHECK, the new row must pass USING, as in
                        // Postgres.
                        WriteCheck::WithCheck { .. } => {
                            let update = &table.policies.update;
                            let clause = update.with_check.as_ref().or(update.using.as_ref());
                            ctx.policy_clause(clause, table, "a", &session)
                        }
                    }
                },
            )
            .await?;
        evidence.charge(read.rows)?;
        let holds = holds
            && match check.check {
                WriteCheck::Insert => self.account_record_holds(schema, table, check, cut).await?,
                _ => true,
            };
        Ok((holds, read.tables))
    }

    /// The checks beside the account tables' insert policies that read
    /// Jazz's account registry and an identity's generation (E2EE protocol
    /// R5, R6): a reset identity (generation above 0) only for an account
    /// not founded by a device-account identity, by a session that isn't a
    /// device-account session, with the account's identity of the
    /// generation before;
    /// a root whose `kind` names how its account was founded. The policies
    /// check the rest, `allowAccountReset` included. True for any other
    /// table.
    async fn account_record_holds(
        &self,
        schema: &Rc<Schema>,
        table: &Table,
        check: &DeferredCheck,
        cut: Cut,
    ) -> Result<bool, Error> {
        use jazz_model::schema::{ACCOUNT_IDENTITIES_TABLE, ACCOUNT_ROOTS_TABLE};
        let names = self.names();
        let logical = Self::logical_table_name(&names, table);
        let identities = logical == ACCOUNT_IDENTITIES_TABLE;
        if !identities && logical != ACCOUNT_ROOTS_TABLE {
            return Ok(true);
        }
        let Some(account) = check.author.author.account_id() else {
            return Ok(false);
        };
        let registry = self.account_registry.borrow().clone();
        if let Some(registry) = &registry
            && registry
                .founded_for_another_audience(&self.conn, account)
                .await
                .map_err(|error| Error::new(ErrorCode::Storage, error))?
        {
            return Ok(false);
        }
        let device_account_session =
            check.author.author.principal_parts().0 == jazz_types::identity::DEVICE_ACCOUNT_ISSUER;
        // A store without the account, or without a registry, has no
        // links: the session's own login founded its account.
        let founded_by_device_account = async || -> Result<bool, Error> {
            let known = match &registry {
                Some(registry) => registry
                    .founded_by_device_account(&self.conn, account)
                    .await
                    .map_err(|error| Error::new(ErrorCode::Storage, error))?,
                None => None,
            };
            Ok(known.unwrap_or(device_account_session))
        };
        if !identities {
            let kind = match self.account_cell(table, check, "kind").await? {
                Some(Value::String(kind)) => kind,
                _ => return Ok(false),
            };
            let founded = if founded_by_device_account().await? {
                "device-account"
            } else {
                "app"
            };
            return Ok(kind == founded);
        }
        let generation = match self.account_cell(table, check, "generation").await? {
            Some(Value::I64(generation)) => generation,
            _ => return Ok(false),
        };
        if generation == 0 {
            return Ok(true);
        }
        if generation < 0 || device_account_session || founded_by_device_account().await? {
            return Ok(false);
        }
        // The account's own identity of the generation before.
        let previous = PolicyExpr::Exists {
            table: ACCOUNT_IDENTITIES_TABLE.to_owned(),
            condition: Box::new(PolicyExpr::And(vec![
                PolicyExpr::Cmp {
                    column: "$createdBy.account".to_owned(),
                    op: CmpOp::Eq,
                    value: crate::tools::PolicyValue::SessionRef(vec!["user".to_owned()]),
                },
                PolicyExpr::Cmp {
                    column: "generation".to_owned(),
                    op: CmpOp::Eq,
                    value: crate::tools::PolicyValue::Literal(crate::tools::Value::BigInt(
                        generation - 1,
                    )),
                },
            ])),
        };
        let session = self.session_of(&check.author);
        self.holds_at(schema, table, check.row, &check.key, Some(cut), |ctx| {
            ctx.policy_clause(Some(&previous), table, "a", &session)
        })
        .await
    }

    /// The table of `schema` that the admitted versions name `logical`:
    /// one of Jazz's system tables, which a view of uploaded rows names by
    /// its stored name.
    fn system_table<'s>(
        names: &crate::names::Names,
        schema: &'s Schema,
        logical: &str,
    ) -> Result<&'s Table, Error> {
        schema
            .table(logical)
            .ok()
            .or_else(|| {
                schema
                    .tables
                    .values()
                    .find(|table| Self::logical_table_name(names, table) == logical)
            })
            .ok_or_else(|| crate::values::query_error(format!("unknown table {logical}")))
    }

    /// The name the admitted versions give `table`. A write uploaded from a
    /// client is staged under the stored view, whose tables are named by
    /// their stored names: a table a later migration introduced is
    /// `name~hash`, which Jazz's fixed names do not match. The owner's
    /// schema is not the source: a running server keeps its first schema
    /// as owner while deployments admit later versions, so the admitted
    /// versions' stored-name map is read.
    fn logical_table_name<'a>(names: &'a crate::names::Names, table: &'a Table) -> &'a str {
        names
            .logical_table(&table.stored)
            .unwrap_or(table.name.as_str())
    }

    /// Cell `column` of the account table row that `check` writes. A write
    /// uploaded from a client is checked through the stored view, whose
    /// columns are named by their stored names (`name~hash`, the name they
    /// were introduced under). The account tables are Jazz's fixed
    /// fragment, never renamed, so a column's stored name starts with its
    /// name.
    async fn account_cell(
        &self,
        table: &Table,
        check: &DeferredCheck,
        column: &str,
    ) -> Result<Option<Value>, Error> {
        let introduced_as = |stored: &str| stored.split('~').next() == Some(column);
        let Some(column) = table
            .column(column)
            .or_else(|| table.stored().find(|c| introduced_as(&c.stored)))
        else {
            return Ok(None);
        };
        let value = match self
            .stored_cell(table, check.row, &check.key, column)
            .await?
        {
            Some(cell) => column_from_sql(column, cell.as_ref(), &self.chunks).await?,
            None => None,
        };
        // A column a later version introduced is stored nullable (older
        // rows lack it): the cell of a row that has it is its value.
        Ok(match value {
            Some(Value::Nullable(Some(inner))) => Some(*inner),
            other => other,
        })
    }

    /// The unit is accepted only if every write's policy also holds on the
    /// state the whole unit leaves behind (SPEC 7, INV-RLS-9): committed
    /// state overlaid with every write of the unit but the row under
    /// check, which is never evidence for itself. A write is checked again
    /// only when a table its policy reads holds a write grounded with or
    /// after it that could have taken its pass away: any write, under a
    /// policy that is not monotone in the rows present, or else one that
    /// replaced a row's earlier content. A unit that only adds rows under
    /// monotone policies is checked once per write.
    ///
    /// The post-state overlays every live row of the unit, so it binds no
    /// id list: a re-check reaches the unit's rows through the policy's
    /// correlated keys, like committed ones, and reads none of them
    /// wholesale. It is not charged to the evidence budget.
    async fn post_state_pass(
        &self,
        rounds: Vec<(DeferredCheck, usize, BTreeSet<String>)>,
        seq: u64,
        inserted: &Arc<UnitInserts>,
        evidence: &mut EvidenceBudget,
    ) -> Result<(), Error> {
        // Per stored table and round: how many writes passed in it, and
        // how many of those replaced a row's earlier content; then suffix
        // sums, so index `r` counts the writes grounded in round `r` or
        // later.
        let last = rounds.iter().map(|(_, r, _)| *r).max().unwrap_or(0);
        let mut later: HashMap<String, (Vec<usize>, Vec<usize>)> = HashMap::new();
        let mut stored_of = Vec::with_capacity(rounds.len());
        for (check, round, _) in &rounds {
            let stored = check.schema.table(&check.table)?.stored.clone();
            let (written, replaced) = later
                .entry(stored.clone())
                .or_insert_with(|| (vec![0; last + 2], vec![0; last + 2]));
            written[*round] += 1;
            if check.replaces {
                replaced[*round] += 1;
            }
            stored_of.push(stored);
        }
        for (written, replaced) in later.values_mut() {
            for r in (0..=last).rev() {
                written[r] += written[r + 1];
                replaced[r] += replaced[r + 1];
            }
        }
        let mut monotone: HashMap<(String, u8), bool> = HashMap::new();
        for ((check, round, tables), stored) in rounds.iter().zip(&stored_of) {
            // The writes grounded with or after this one, in the tables its
            // policy reads, other than its own.
            let (mut others, mut others_replacing) = (0, 0);
            for table in tables {
                if let Some((written, replaced)) = later.get(table) {
                    others += written[*round];
                    others_replacing += replaced[*round];
                }
            }
            if tables.contains(stored) {
                others -= 1;
                others_replacing -= usize::from(check.replaces);
            }
            if others == 0 {
                continue;
            }
            if others_replacing == 0 {
                let key = (check.table.clone(), check.check.kind());
                let grows = match monotone.get(&key) {
                    Some(grows) => *grows,
                    None => {
                        let grows = self.write_policy_is_monotone(&check.schema, check)?;
                        monotone.insert(key, grows);
                        grows
                    }
                };
                if grows {
                    continue;
                }
            }
            let cut = Cut {
                kind: CutKind::Snapshot,
                unsettled: false,
                seq: self.own_pos(seq.saturating_sub(1)),
                own: self.own_rank(seq),
                extra: Vec::new(),
                overlay: Some(CutOverlay::Except {
                    table: stored.clone(),
                    row: *check.row.0.as_bytes(),
                    key: check.key.clone(),
                }),
                inserted: inserted.clone(),
            };
            if !self
                .write_check_holds(&check.schema, check, cut, evidence)
                .await?
                .0
            {
                return Err(write_check_denied(check));
            }
        }
        Ok(())
    }

    /// Whether `check`'s policy can only go from denied to allowed as rows
    /// are added: then a pass survives the unit's later inserts and
    /// restores, and only its updates can take it away.
    fn write_policy_is_monotone(
        &self,
        schema: &Schema,
        check: &DeferredCheck,
    ) -> Result<bool, Error> {
        let table = schema.table(&check.table)?;
        let governing = schema.policies_from.as_deref().unwrap_or(schema);
        let Some(table) = governing.by_stored(&table.stored) else {
            return Ok(true);
        };
        let policy = match check.check {
            WriteCheck::Insert => table.policy(Operation::Insert),
            WriteCheck::Restore => table.policy(Operation::Update),
            WriteCheck::WithCheck { .. } => {
                let update = &table.policies.update;
                update.with_check.as_ref().or(update.using.as_ref())
            }
        };
        Ok(policy.is_none_or(|policy| {
            policy_is_monotone(governing, table, policy, &mut BTreeSet::new())
        }))
    }

    /// Whether the row was live in the state a unit written at `seq` was
    /// made over.
    async fn was_live_before(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<bool, Error> {
        Ok(self.deleted_before(table, row, key, seq).await? == Some(false))
    }

    /// Whether the row had any version, live or deleted, in the state a
    /// unit written at `seq` was made over.
    async fn existed_before(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<bool, Error> {
        Ok(self.deleted_before(table, row, key, seq).await?.is_some())
    }

    async fn deleted_before(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<Option<bool>, Error> {
        let before = seq.saturating_sub(1);
        let cut = Cut {
            kind: CutKind::Snapshot,
            unsettled: false,
            seq: self.own_pos(before),
            own: self.own_rank(before),
            extra: Vec::new(),
            overlay: None,
            inserted: Arc::default(),
        };
        Ok(self
            .existing_at(&table.stored, row, key, Some(&cut))
            .await?
            .map(|(_, deleted)| deleted))
    }

    /// A USING or read-for-write check of the row a write acts on
    /// (SPEC 7, INV-RLS-9). While a unit is decided
    /// ([`Store::defer_checks`]: at the authority on upload, in a relay's
    /// admission, and in a node's own commit) such a check reads committed
    /// state, as the grounding's first round does: the row as it stood
    /// before the unit and the policy's other rows likewise, never the
    /// unit's own earlier writes. So the unit's decision does not depend on
    /// the order of its writes, and no write vouches for another's USING.
    /// A branch-head row the unit copied from its base acts on that base
    /// row, as the unit's first write to it did. A row the unit created or
    /// revived has no committed state to act on: the end-state check of
    /// its first write ([`Store::write_check`]) decides it. For such a row,
    /// and outside a unit, this returns `None`: the caller checks the
    /// current version.
    async fn holds_on_acted_row(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
        policy: impl FnOnce(&mut Ctx<'_>) -> Result<String, Error>,
    ) -> Result<Option<bool>, Error> {
        let Some((key, cut)) = self.acted_row_cut(table, row, key, seq).await? else {
            return Ok(None);
        };
        self.holds_as_of(active_schema, table, row, &key, Some(cut), policy)
            .await
            .map(Some)
    }

    /// The branch key and cut [`Store::holds_on_acted_row`] checks a write
    /// of the unit at `seq` on: the row as it was before the unit, which is
    /// the state the check reads. `None` outside a unit, or when the row
    /// was not live before it.
    async fn acted_row_cut(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<Option<(Vec<u8>, Cut)>, Error> {
        if self.deferred.borrow().is_none() {
            return Ok(None);
        }
        let acted = if self.was_live_before(table, row, key, seq).await? {
            key.to_vec()
        } else {
            let base = self
                .inherited_heads
                .borrow()
                .get(&(table.stored.clone(), *row.0.as_bytes(), key.to_vec()))
                .cloned();
            match base {
                Some(from) if self.was_live_before(table, row, &from, seq).await? => from,
                _ => return Ok(None),
            }
        };
        let cut = Cut {
            kind: CutKind::Snapshot,
            unsettled: false,
            seq: self.own_pos(seq.saturating_sub(1)),
            own: self.own_rank(seq),
            extra: Vec::new(),
            overlay: Some(CutOverlay::Grounded(Arc::default())),
            inserted: Arc::default(),
        };
        Ok(Some((acted, cut)))
    }

    /// Whether the space key delivery `row` of `deliveries`, on branch
    /// `key`, is superseded for its recipient (E2EE protocol R1), on the
    /// rows `cut` shows (current state without one): the recipient holds a
    /// later version that a run of ordinary rotations reaches from the
    /// delivery's version, or has no row in `members`.
    ///
    /// A rotation is a row of `successors` of the same space. It is
    /// ordinary when its `predecessor` and `historyEpochId` are both the
    /// version before, so a rotation whose `history` wraps an older version
    /// (a recovery rotation) ends the run. The recipient holds the version
    /// a rotation creates by a live delivery of it, or as its author.
    ///
    /// The run is walked one version at a time, nearest first: each step
    /// seeks the successors' index on `(scopeId, identifier, predecessor)`,
    /// and each version reached the deliveries' index on `(scopeId,
    /// identifier, recipientAccountId, keyEpochId)`, so the work grows with
    /// the versions walked, not with the rows stored. Each version is
    /// visited once, so the walk ends.
    #[allow(clippy::too_many_arguments)]
    async fn delivery_superseded(
        &self,
        schema: &Schema,
        deliveries: &Table,
        successors: &Table,
        members: &Table,
        row: RowUuid,
        key: &[u8],
        cut: Option<Cut>,
    ) -> Result<bool, Error> {
        // A view of uploaded rows names a column a later migration
        // introduced by its stored name (`name~hash`).
        let column = |table: &Table, name: &str| -> Result<String, Error> {
            if matches!(name, "id" | "_branch") {
                return Ok(format!("x.{name}"));
            }
            table
                .column(name)
                .or_else(|| {
                    table
                        .stored()
                        .find(|c| c.stored.split('~').next() == Some(name))
                })
                .map(|c| format!("x.{}", quote(&c.stored)))
                .ok_or_else(|| {
                    crate::values::query_error(format!("unknown column `{}.{name}`", table.name))
                })
        };
        let namespace = self.identity_namespace(schema.policy_schema()).await?;
        // `SELECT what` over the rows of `table` the cut shows that match
        // `conditions`, each a column equal to a value: the statement and
        // its parameters.
        let select = |table: &Table,
                      what: &[&str],
                      conditions: &[(&str, Sql)]|
         -> Result<(String, Vec<Sql>), Error> {
            let binding = BTreeMap::new();
            let claims = Session::default();
            let mut ctx = Ctx::new(schema, None, &claims, &binding)
                .with_cut(cut.clone(), false)
                .with_namespace(namespace);
            let source = ctx.source(table)?;
            let mut params = std::mem::take(&mut ctx.params);
            let mut wheres = Vec::new();
            for (name, value) in conditions {
                params.push(value.clone());
                wheres.push(format!("{} = ?{}", column(table, name)?, params.len()));
            }
            let what = what
                .iter()
                .map(|name| column(table, name))
                .collect::<Result<Vec<_>, _>>()?;
            Ok((
                format!(
                    "SELECT {} FROM {source} AS x WHERE {}",
                    what.join(", "),
                    wheres.join(" AND ")
                ),
                params,
            ))
        };
        let live = |sql: String| format!("{sql} AND (x._state & {STATE_DELETED}) = 0");
        let exists = async |(sql, params): (String, Vec<Sql>)| -> Result<bool, Error> {
            self.check_row(&format!("SELECT EXISTS ({})", live(sql)), &params, |r| {
                r.get::<_, i64>(0)
            })
            .await
            .map(|found| found != 0)
            .map_err(storage)
        };
        let blob = |value: &[u8]| Sql::Blob(value.to_vec());

        // The delivery as the check reads it.
        let (sql, params) = select(
            deliveries,
            &["scopeId", "identifier", "keyEpochId", "recipientAccountId"],
            &[("id", blob(row.0.as_bytes())), ("_branch", blob(key))],
        )?;
        let cells: Option<[Option<Vec<u8>>; 4]> = self
            .check_row(&sql, &params, |r| {
                Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?])
            })
            .await
            .optional()
            .map_err(storage)?;
        let Some(
            [
                Some(scope),
                Some(identifier),
                Some(version),
                Some(recipient),
            ],
        ) = cells
        else {
            return Ok(false);
        };
        let space = |rest: &[(&'static str, &[u8])]| -> Vec<(&'static str, Sql)> {
            [("scopeId", &scope[..]), ("identifier", &identifier[..])]
                .iter()
                .chain(rest)
                .map(|(name, value)| (*name, blob(value)))
                .collect()
        };

        if !exists(select(
            members,
            &["id"],
            &space(&[("accountId", &recipient)]),
        )?)
        .await?
        {
            return Ok(true);
        }
        let mut seen = BTreeSet::from([version.clone()]);
        let mut walk = std::collections::VecDeque::from([version]);
        while let Some(epoch) = walk.pop_front() {
            let (sql, params) = select(
                successors,
                &["epochId", "authorAccountId"],
                &space(&[("predecessor", &epoch), ("historyEpochId", &epoch)]),
            )?;
            let rotations: Vec<(Option<Vec<u8>>, Option<Vec<u8>>)> = self
                .check_rows(&live(sql), &params, |r| Ok((r.get(0)?, r.get(1)?)))
                .await
                .map_err(storage)?;
            for (next, author) in rotations {
                let Some(next) = next else { continue };
                if author.as_deref() == Some(&recipient[..])
                    || exists(select(
                        deliveries,
                        &["id"],
                        &space(&[("recipientAccountId", &recipient), ("keyEpochId", &next)]),
                    )?)
                    .await?
                {
                    return Ok(true);
                }
                if seen.insert(next.clone()) {
                    walk.push_back(next);
                }
            }
        }
        Ok(false)
    }

    /// Whether `row`'s current version on branch `key` is a tombstone.
    async fn is_deleted_version(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
    ) -> Result<bool, Error> {
        let sql = format!(
            "SELECT (_state & {STATE_DELETED}) <> 0 FROM {} WHERE id = ?1 AND _branch = ?2",
            quote(&table.stored)
        );
        let deleted: Option<i64> = self
            .conn
            .cached_row(
                &sql,
                crate::storage::params![row.0.as_bytes().to_vec(), key],
                |r| r.get(0),
            )
            .await
            .optional()
            .map_err(storage)?;
        Ok(deleted.is_none_or(|d| d != 0))
    }

    async fn check_clause(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        author: &Principal,
        clause: Option<&crate::tools::PolicyExpr>,
    ) -> Result<bool, Error> {
        let session = self.session_of(author);
        self.holds(active_schema, table, row, key, |ctx| {
            ctx.policy_clause(clause, table, "a", &session)
        })
        .await
    }

    /// Who this database's own writes are attributed to: its author, or for
    /// the internal authority, the system at this node (as Jazz attributes
    /// system writes to the node that made them).
    fn stamp_author(&self) -> AuthorSubject {
        match self.identity.author {
            AuthorSubject::SYSTEM => AuthorSubject::system_at(self.system_node),
            author => author,
        }
    }

    /// The interned code of an author's account and principal. Rows store
    /// this small integer instead of repeating them in every version;
    /// codes are local to this database and resolved back at egress.
    async fn author_code(&self, key: &AuthorKey) -> Result<i64, Error> {
        {
            let authors = self.authors.borrow();
            if let Some(code) = authors.codes.get(key) {
                return Ok(*code);
            }
            if let Some((code, rollbacks)) = authors.uncommitted.get(key)
                && *rollbacks == crate::values::rollbacks(&self.conn)
            {
                return Ok(*code);
            }
        }
        let (account, issuer, subject) = key;
        let account = account.as_bytes().to_vec();
        let find = async |conn: &Storage<Driver>| {
            conn.cached_row(
                "SELECT n FROM _jazz_authors WHERE account = ?1 AND issuer = ?2 AND subject = ?3",
                crate::storage::params![account, issuer, subject],
                |row| row.get::<_, i64>(0),
            )
            .await
            .optional()
            .map_err(storage)
        };
        let code = match find(&self.conn).await? {
            Some(code) => code,
            None => {
                self.exec(
                    "INSERT INTO _jazz_authors (account, issuer, subject) VALUES (?1, ?2, ?3)",
                    crate::storage::params![account, issuer, subject],
                )
                .await
                .map_err(storage)?;
                self.conn.last_insert_rowid().await.map_err(storage)?
            }
        };
        self.remember_author(key, code);
        Ok(code)
    }

    /// Cache an author's code. One interned inside a savepoint (a
    /// transaction overlay, a batch that may fail) is undone by its
    /// rollback, and its code may then go to another author: until it is
    /// committed it holds only while no rollback happened.
    fn remember_author(&self, key: &AuthorKey, code: i64) {
        let mut authors = self.authors.borrow_mut();
        if self.conn.is_autocommit() {
            authors.uncommitted.remove(key);
            authors.codes.insert(key.clone(), code);
            authors.parts.insert(code, key.clone());
        } else {
            let rollbacks = crate::values::rollbacks(&self.conn);
            authors.uncommitted.insert(key.clone(), (code, rollbacks));
        }
    }

    /// The account and principal an author code stands for.
    async fn author_parts(&self, code: i64) -> Result<AuthorKey, Error> {
        if let Some(parts) = self.authors.borrow().parts.get(&code) {
            return Ok(parts.clone());
        }
        let (account, issuer, subject): (Vec<u8>, String, String) = self
            .conn
            .cached_row(
                "SELECT account, issuer, subject FROM _jazz_authors WHERE n = ?1",
                [code],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .await
            .map_err(storage)?;
        let account = uuid::Uuid::from_slice(&account)
            .map_err(|e| Error::new(ErrorCode::Storage, format!("author account: {e}")))?;
        let parts = (account, issuer, subject);
        self.remember_author(&parts, code);
        Ok(parts)
    }

    fn validate_write_cells(
        &self,
        write: &WriteTable,
        cells: &BTreeMap<String, Value>,
    ) -> Result<(), Error> {
        self.validate_named_cells(
            &write.source,
            cells
                .iter()
                .map(|(name, value)| (write.column_name(name), value)),
        )
    }

    fn validate_named_cells<'a>(
        &self,
        table: &Table,
        cells: impl Iterator<Item = (&'a str, &'a Value)>,
    ) -> Result<(), Error> {
        for (name, value) in cells {
            if name.starts_with('$') {
                return Err(rejected(format!(
                    "`{}.{name}` is engine-maintained provenance and cannot be written",
                    table.name
                )));
            }
            let Some(column) = table.column(name) else {
                return Err(rejected(format!("unknown column `{}.{name}`", table.name)));
            };
            if let Some(variants) = &column.variants {
                for variant in crate::values::enum_names(value) {
                    if !variants.iter().any(|v| v == variant)
                        && !self
                            .kept_variants
                            .borrow()
                            .get(&(table.name.clone(), name.to_owned()))
                            .is_some_and(|kept| kept.contains(variant))
                    {
                        return Err(rejected(format!(
                            "`{}.{name}`: `{variant}` is not one of its variants",
                            table.name
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// A written cell must be of its column's type: writes from any replica
    /// land here, so the store never holds a value its schema does not
    /// describe. A nullable column also takes the bare value; a large
    /// value's reference is checked where it is bound.
    fn check_cell<'a>(
        column: &crate::values::Column,
        value: &'a Value,
        cells: Cells,
    ) -> Result<&'a Value, Error> {
        let mut bare = value;
        while let Value::Nullable(Some(inner)) = bare {
            bare = inner;
        }
        if matches!(bare, Value::Large(_)) {
            return Ok(bare);
        }
        // A moved row keeps a null its version reads by a default.
        if cells == Cells::Carried
            && matches!(bare, Value::Nullable(None))
            && column.null_cell().is_some()
        {
            return Ok(bare);
        }
        let ty = match (&column.ty, value) {
            (ValueType::Nullable(inner), value) if !matches!(value, Value::Nullable(_)) => inner,
            (ty, _) => ty,
        };
        value.check_type(ty).map_err(|error| match value {
            Value::Nullable(None) => rejected(format!("`{}` is required", column.name)),
            _ => rejected(format!("`{}`: {error}", column.name)),
        })?;
        if let Some(json) = &column.json_type
            && cells == Cells::Authored
        {
            json.check(value, &column.name).map_err(rejected)?;
        }
        Ok(bare)
    }

    /// A cell for stored column `column` of stored table `table` written
    /// as plain SQL keeps a value (a lens's cell, an image from another
    /// store): an enum variant's name as its tag here.
    async fn enum_cell(&self, table: &str, column: &str, cell: Sql) -> Result<Sql, Error> {
        let Sql::Text(text) = &cell else {
            return Ok(cell);
        };
        let names = self.names();
        let Some(ty) = names
            .stored_type(table, column)
            .filter(|ty| crate::values::is_enum_type(ty))
        else {
            return Ok(cell);
        };
        // The cell is the value as plain SQL stores it: a name, or a JSON
        // array of them.
        let value = if crate::values::is_array_type(ty) {
            let json: serde_json::Value = serde_json::from_slice(text)
                .map_err(|e| Error::new(ErrorCode::Storage, format!("array cell: {e}")))?;
            let serde_json::Value::Array(items) = json else {
                return Ok(cell);
            };
            Value::Array(
                items
                    .into_iter()
                    .map(|item| match item {
                        serde_json::Value::String(name) => Value::String(name),
                        _ => Value::Nullable(None),
                    })
                    .collect(),
            )
        } else {
            Value::String(String::from_utf8_lossy(text).into_owned())
        };
        self.enum_value_cell(table, column, &value).await
    }

    /// Enum `value` as stored enum column `column` of stored table
    /// `table`'s cell: its variants' tags there, interned if new.
    async fn enum_value_cell(
        &self,
        table: &str,
        column: &str,
        value: &Value,
    ) -> Result<Sql, Error> {
        self.names()
            .intern(&self.conn, table, column, &crate::values::enum_names(value))
            .await?;
        let tags = self.names().tags().column(table, column);
        let cell = crate::values::enum_cell(&tags.borrow(), value)?;
        Ok(cell.unwrap_or(Sql::Null))
    }

    fn bind_value(value: &Value) -> Result<Sql, Error> {
        to_sql(value)?.ok_or_else(|| unsupported("storing NaN"))
    }

    /// A value as the cell `column` stores. A string, JSON or bytes value
    /// above the inline threshold is chunked: its nodes are stored in this
    /// transaction and the cell holds their descriptor.
    async fn bind_cell(
        &self,
        table: &Table,
        column: &crate::values::Column,
        value: &Value,
        cells: Cells,
    ) -> Result<Sql, Error> {
        let inner = Self::check_cell(column, value, cells)?;
        if column.is_enum() {
            // Every variant a version declares has a tag; a write's are
            // checked against them, but a lens or merge may still carry a
            // removed one.
            self.names()
                .intern(
                    &self.conn,
                    &table.stored,
                    &column.stored,
                    &crate::values::enum_names(value),
                )
                .await?;
            return column
                .cell_sql(value)?
                .ok_or_else(|| unsupported("storing NaN"));
        }
        let logical = match inner {
            Value::String(text) => text.as_bytes(),
            Value::Bytes(bytes) => bytes.as_slice(),
            Value::Large(large) => {
                self.refuse_latest_only_large(table)?;
                return self.bind_large(column, large, cells).await;
            }
            _ => return Self::bind_value(value),
        };
        if logical.len() <= crate::large::inline_max(column) || !crate::large::large_capable(column)
        {
            return Self::bind_value(value);
        }
        self.refuse_latest_only_large(table)?;
        let prepared = jazz_types::large_values::prepare(crate::large::kind(column), logical)
            .map_err(|e| rejected(format!("`{}`: {e}", column.name)))?;
        crate::large::store(&self.conn, &self.chunks, &prepared, self.client().is_some()).await?;
        Ok(Sql::Integer(
            crate::large::intern(&self.conn, &self.chunks, &prepared.value_ref).await?,
        ))
    }

    /// A chunked value names the version it extends (a delta) or proves
    /// access through (SPEC 19.4, 19.8), which a latest-only table drops
    /// (SPEC 4 §4.9), so such a table holds inline values only.
    fn refuse_latest_only_large(&self, table: &Table) -> Result<(), Error> {
        if self.latest_only(&table.stored) {
            return Err(unsupported(format!(
                "a value over {} bytes in latest-only table `{}`",
                jazz_types::large_values::INLINE_VALUE_MAX_BYTES,
                table.name
            )));
        }
        Ok(())
    }

    fn check_large_kind(
        column: &crate::values::Column,
        large: &jazz_types::large_values::LargeValueRef,
    ) -> Result<(), Error> {
        if !crate::large::large_capable(column) || large.kind != crate::large::kind(column) {
            return Err(rejected(format!(
                "`{}` does not hold {:?} large values",
                column.name, large.kind
            )));
        }
        Ok(())
    }

    /// A chunked value written by reference: an edit's consolidated tree
    /// (stored now, inside the write's transaction), or a tree whose nodes
    /// this store already holds. An authored JSON value is checked whole,
    /// wherever its tree is complete here: always at the authority, so no
    /// writer gets past a schema by sending a value large enough to chunk.
    async fn bind_large(
        &self,
        column: &crate::values::Column,
        large: &jazz_types::large_values::LargeValueRef,
        cells: Cells,
    ) -> Result<Sql, Error> {
        Self::check_large_kind(column, large)?;
        let possession = self.possession.borrow().clone();
        let mut complete = true;
        let prepared = self
            .pending_nodes
            .borrow()
            .iter()
            .find(|prepared| prepared.value_ref.root == large.root)
            .cloned();
        if let Some(prepared) = prepared {
            crate::large::store(&self.conn, &self.chunks, &prepared, self.client().is_some())
                .await?;
        } else if self.derived.borrow().contains(large) {
            // Derived here from a stored tree by an append or splice.
            #[cfg(any(test, feature = "testing"))]
            DERIVED_BINDS.with(|binds| binds.set(binds.get() + 1));
            complete = self.client().is_none();
        } else if let Some(possession) = &possession
            && !crate::large::possessed(&self.conn, &self.chunks, large, possession).await?
        {
            // Answered as for absent nodes: no oracle for what this store
            // holds for others (SPEC 19.9).
            return Err(rejected(format!(
                "`{}`: the large-value descriptor names chunks this store does not hold",
                column.name
            )));
        } else if self.client().is_some() {
            // A replica's tree may be only partly fetched: the authority
            // checks the value when it admits the write. Only replicas skip
            // `admit` here. Should another path ever skip it, the
            // authority's cache of checked tails still notes no extension of
            // such a cell (`Chunks::note_derived_tail`).
            complete = false;
        } else {
            // An authority admits a descriptor only over a complete, honest
            // tree. A replica's edits build on trees its upstream holds,
            // which it may have only partly fetched.
            if !crate::large::root_is_local(&self.conn, large).await? {
                return Err(rejected(format!(
                    "`{}`: the large-value descriptor names chunks this store does not hold",
                    column.name
                )));
            }
            crate::large::admit(&self.conn, &self.chunks, large).await?;
        }
        if let Some(json) = &column.json_type
            && cells == Cells::Authored
            && complete
        {
            let bytes = self.chunks.value_bytes(large).await?;
            let text = std::str::from_utf8(&bytes).map_err(|_| {
                rejected(format!(
                    "invalid JSON for column `{}`: not UTF-8",
                    column.name
                ))
            })?;
            json.check_text(text, &column.name).map_err(rejected)?;
        }
        if let Some(possession) = &possession {
            possession.settle.borrow_mut().push(large.root.object_hash);
        }
        self.large_cell(large, crate::large::inline_max(column))
            .await
    }

    /// Settle the receipts of the trees the applied commit's cells proved
    /// (SPEC 19.4): only after all its cells, which may share nodes.
    async fn settle_possession(&self) -> Result<(), Error> {
        let Some(possession) = self.possession.borrow().clone() else {
            return Ok(());
        };
        for root in possession.settle.take() {
            crate::large::settle_receipts(&self.conn, &root, &possession.author).await?;
        }
        Ok(())
    }

    /// The cell of a chunked value received from upstream: always the
    /// chunked cell. Receiving a descriptor never pulls nodes (SPEC 19.8),
    /// so one at or under this column's threshold (from a peer under
    /// another threshold or schema) is not read to inline it; cells are
    /// store-local, and its first local write stores it canonically.
    async fn received_cell(
        &self,
        large: &jazz_types::large_values::LargeValueRef,
    ) -> Result<Sql, Error> {
        Ok(Sql::Integer(
            crate::large::intern(&self.conn, &self.chunks, large).await?,
        ))
    }

    /// The cell of a chunked value this store holds the chunks for, in a
    /// column whose inline threshold is `inline_max`
    /// ([`crate::large::inline_max`]). A value an edit shrank to the
    /// threshold is stored inline, so each logical value has exactly one
    /// inline cell.
    async fn large_cell(
        &self,
        large: &jazz_types::large_values::LargeValueRef,
        inline_max: usize,
    ) -> Result<Sql, Error> {
        if large.byte_length <= inline_max as u64 {
            let bytes = self.chunks.value_bytes(large).await?;
            return Ok(crate::large::inline_cell(large.kind, bytes));
        }
        Ok(Sql::Integer(
            crate::large::intern(&self.conn, &self.chunks, large).await?,
        ))
    }

    /// Every stored column of `table`, including ones only other schema
    /// views know: history and copy-on-write carry whole stored rows.
    fn columns_list(&self, table: &Table) -> String {
        let physical_schema = self.physical();
        let physical = physical_schema.tables.get(&table.stored).unwrap_or(table);
        physical
            .stored()
            .map(|c| format!(", {}", quote(&c.stored)))
            .collect()
    }

    /// The stored value of `column` in `row` on branch `key`, if any.
    async fn cell_at(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        column: &str,
    ) -> Result<Option<Value>, Error> {
        let Some(column) = table.columns.iter().find(|c| c.name == column) else {
            return Ok(None);
        };
        match self.stored_cell(table, row, key, column).await? {
            Some(cell) => column_from_sql(column, cell.as_ref(), &self.chunks).await,
            None => Ok(None),
        }
    }

    /// Chunk a write's string, JSON and bytes cells above the inline
    /// threshold once, up front: each becomes a reference to its prepared
    /// tree, which the returned edits carry until the write applies. The
    /// write then travels (to the authority, in a pending upload, through
    /// every overlay replay) as that reference instead of the whole value,
    /// and its nodes are pushed as chunks ahead of it.
    ///
    /// A root update over a chunked value writes the edit that makes it
    /// ([`Self::whole_write_as_edit`]): an editor that writes its document
    /// whole on every keystroke costs a few bytes per keystroke, on the wire
    /// and in history.
    async fn chunk_large_cells(&self, prepared: &mut PreparedWrite) -> Result<LargeEdits, Error> {
        let mut edits = LargeEdits::default();
        let write = &*prepared.layout;
        let op = &mut prepared.op;
        let (row, cells, mut insert_only) = match op {
            StagedOp::Insert(_, c, _) => (None, c, None),
            StagedOp::Update(_, r, c, o) => {
                let root = matches!(o.target, crate::options::WriteTarget::Root);
                (root.then_some((*r, o.identity.clone())), c, None)
            }
            StagedOp::Upsert(_, r, c, created, o) => {
                let root = matches!(o.target, crate::options::WriteTarget::Root);
                (root.then_some((*r, o.identity.clone())), c, Some(created))
            }
            StagedOp::Restore(_, _, Some(c), _) => (None, c, None),
            _ => return Ok(edits),
        };
        let table = &write.table;
        for column in &table.columns {
            if !crate::large::large_capable(column) {
                continue;
            }
            // A created row's cells are new values: no edit of the row's.
            let (mut value, base) = if let Some(value) = cells.get_mut(&column.name) {
                (value, row.as_ref())
            } else if let Some(value) = insert_only.as_mut().and_then(|c| c.get_mut(&column.name)) {
                (value, None)
            } else {
                continue;
            };
            while let Value::Nullable(Some(inner)) = value {
                value = inner;
            }
            let logical = match &*value {
                Value::String(text) => text.as_bytes(),
                Value::Bytes(bytes) => bytes.as_slice(),
                _ => continue,
            };
            if logical.len() <= crate::large::inline_max(column) {
                continue;
            }
            if let Some((row, identity)) = base {
                let marks = (
                    self.derived.borrow().len(),
                    self.pending_nodes.borrow().len(),
                );
                let read = large_ops::PreparedCell::new(
                    write.policies.clone(),
                    &write.source.name,
                    *row,
                    &write
                        .source
                        .by_stored_column(&column.stored)
                        .unwrap_or(column)
                        .name,
                );
                if let Ok(read) = read
                    && let Some(edited) = self
                        .whole_write_as_edit(&read, logical, identity.clone())
                        .await
                {
                    // The write carries what the edit made, as any edit's does.
                    edits
                        .derived
                        .extend(self.derived.borrow_mut().drain(marks.0..));
                    edits
                        .pending_nodes
                        .extend(self.pending_nodes.borrow_mut().drain(marks.1..));
                    *value = edited;
                    continue;
                }
            }
            let prepared = jazz_types::large_values::prepare(crate::large::kind(column), logical)
                .map_err(|e| rejected(format!("`{}`: {e}", column.name)))?;
            *value = Value::Large(Box::new(prepared.value_ref.clone()));
            edits.pending_nodes.push(Rc::new(prepared));
        }
        Ok(edits)
    }

    /// Turn a write's counter cells from the values it sets into the
    /// changes it makes to what this node holds (see [`crate::merge`]).
    async fn counter_deltas(&self, prepared: &mut PreparedWrite) -> Result<(), Error> {
        let write = &*prepared.layout;
        let table = &write.table;
        let op = &mut prepared.op;
        let (row, cells, target) = match op {
            StagedOp::Update(_, r, c, o) => (*r, c, &o.target),
            StagedOp::Upsert(_, r, c, _, o) => (*r, c, &o.target),
            _ => return Ok(()),
        };
        let counters: Vec<String> = cells
            .keys()
            .filter(|name| {
                table
                    .columns
                    .iter()
                    .any(|c| &c.name == *name && c.merge == MergeStrategy::Counter)
            })
            .cloned()
            .collect();
        if counters.is_empty() {
            return Ok(());
        }
        let target = Target::of(target, self).await?;
        let held_at = match self.locate(table, row, &target).await? {
            Located::Row {
                key,
                deleted: false,
                ..
            } => Some(key),
            Located::Inherited { from, .. } => Some(from),
            _ => None,
        };
        for name in counters {
            let seen = match &held_at {
                Some(key) => self.cell_at(table, row, key, &name).await?,
                None => None,
            };
            let delta = crate::merge::counter_delta(&name, &cells[&name], seen.as_ref())?;
            cells.insert(name, delta);
        }
        Ok(())
    }

    /// A write's merged cells against what branch `held` (if any) holds:
    /// counter changes added, g-sets unioned, and on the authority text
    /// merged over the write's base. `at` is the branch key and seq the
    /// write lands at.
    async fn merged_cells(
        &self,
        table: &Table,
        row: RowUuid,
        held: Option<&[u8]>,
        at: Option<(&[u8], u64)>,
        mut cells: BTreeMap<String, Value>,
    ) -> Result<BTreeMap<String, Value>, Error> {
        for column in &table.columns {
            let Some(value) = cells.get(&column.name) else {
                continue;
            };
            // The first write of a row says its number whole in every version.
            if let Some((_, seq)) = at.filter(|_| held.is_some())
                && column.is_integer()
            {
                self.admit_number(table, column, seq).await?;
            }
            let merged = match column.merge {
                MergeStrategy::Lww => continue,
                // An encrypted text column's stored `bytes` (SPEC 4
                // `INV-HIST-24`): Core cannot read its values, so it never
                // merges them: it decides and records its merges as marks
                // (E2EE §5.7, `text_merged`).
                MergeStrategy::Text | MergeStrategy::Markdown | MergeStrategy::Html
                    if matches!(column.ty, ValueType::Bytes)
                        && !text_marks::sealed_text(column) =>
                {
                    continue;
                }
                MergeStrategy::Text | MergeStrategy::Markdown | MergeStrategy::Html => {
                    match self
                        .text_merged(table, row, held, at, column, value)
                        .await?
                    {
                        Some(merged) => self.merged_text(table, row, held, column, merged).await?,
                        None => continue,
                    }
                }
                MergeStrategy::Counter | MergeStrategy::GSet => {
                    let current = match held {
                        Some(key) => self.cell_at(table, row, key, &column.name).await?,
                        None => None,
                    };
                    if column.merge == MergeStrategy::Counter {
                        crate::merge::counter_apply(
                            &column.name,
                            &column.ty,
                            current.as_ref(),
                            value,
                        )?
                    } else {
                        crate::merge::gset_union(&column.name, current.as_ref(), value)?
                    }
                }
            };
            cells.insert(column.name.clone(), merged);
        }
        Ok(cells)
    }

    /// A text merge's result as the column stores it. Over a chunked held
    /// value, it is that value with the one splice that makes the merge, so
    /// the merge costs its epoch a few bytes and travels as an edit, as the
    /// keystrokes it merges did; any other merge is written whole.
    async fn merged_text(
        &self,
        table: &Table,
        row: RowUuid,
        held: Option<&[u8]>,
        column: &crate::values::Column,
        merged: String,
    ) -> Result<Value, Error> {
        // A held value this store cannot read here (its chunks not fetched)
        // leaves the merge whole, as a whole write is left.
        let edited = match held {
            Some(held) if merged.len() > crate::large::inline_max(column) => {
                (async {
                    let cell = self
                        .stored_cell(table, row, held, column)
                        .await
                        .ok()
                        .flatten()?;
                    self.as_edit_of(&table.name, column, cell, merged.as_bytes())
                        .await
                })
                .await
            }
            _ => None,
        };
        let value = edited.unwrap_or(Value::String(merged));
        Ok(if column.nullable() {
            Value::Nullable(Some(Box::new(value)))
        } else {
            value
        })
    }

    /// A column's stored cell in branch `key` of a row: its SQLite value,
    /// before chunks are read.
    async fn stored_cell(
        &self,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        column: &crate::values::Column,
    ) -> Result<Option<Sql>, Error> {
        let sql = format!(
            "SELECT {} FROM {} WHERE id = ?1 AND _branch = ?2",
            quote(&column.stored),
            quote(&table.stored)
        );
        self.conn
            .cached_row(
                &sql,
                crate::storage::params![row.0.as_bytes().to_vec(), key],
                |r| r.get(0),
            )
            .await
            .optional()
            .map_err(storage)
    }

    /// A text write merged on the authority (SPEC 4 §4.3): when a version
    /// its writer never saw authored the column, the merge of the value it
    /// was built on, the value held and its own; `None` keeps its value as
    /// sent. Every text write of an upload notes its value as sent (none
    /// when unmerged): a later write built on it, in the same upload or a
    /// later one, was built on that value.
    async fn text_merged(
        &self,
        table: &Table,
        row: RowUuid,
        held: Option<&[u8]>,
        at: Option<(&[u8], u64)>,
        column: &crate::values::Column,
        value: &Value,
    ) -> Result<Option<String>, Error> {
        let Some((key, seq)) = at else {
            return Ok(None);
        };
        if text_marks::sealed_text(column) {
            self.note_authored(table, row, key, &column.stored);
        }
        let version = (table.stored.clone(), row, key.to_vec());
        let built = self.merge_bases.borrow().get(&version).copied();
        let source = match built {
            Some(built) => MergeSource::Chain(built),
            None => match self.inherited_merge_bases.borrow().get(&version).cloned() {
                Some((from, built, frozen)) => MergeSource::Inherited {
                    from,
                    built,
                    frozen,
                },
                None => return Ok(None),
            },
        };
        // A serializable write never reaches the merge (`INV-TX-20`): one
        // whose row has a version its writer never saw is refused once the
        // unit is applied (`check_serializable_bases`), and over a current
        // image the decision would take the fast path. It stands as sent,
        // with no decision and no mark.
        if self.serializable_unit.get() {
            if !text_marks::sealed_text(column) {
                self.as_sent
                    .borrow_mut()
                    .entry(version)
                    .or_default()
                    .insert(column.stored.clone(), None);
            }
            return Ok(None);
        }
        // Decide first, from metadata alone, for every text column.
        self.decide_text(table, row, held, (key, seq), &source, column, value)
            .await?;
        // An encrypted column's write stands as sent: the decision is its
        // mark (E2EE §5.7), and the version is the value as sent, so it
        // keeps no as-sent version and stays as written (SPEC 8 §8.3).
        if text_marks::sealed_text(column) {
            return Ok(None);
        }
        let merged = self
            .text_merge(table, row, held, key, column, value)
            .await?;
        let (merged, sent) = match merged {
            Some((merged, cell)) => (Some(merged), Some((value.clone(), cell))),
            None => (None, None),
        };
        self.as_sent
            .borrow_mut()
            .entry(version)
            .or_default()
            .insert(column.stored.clone(), sent);
        Ok(merged)
    }

    /// Note, for each branch-view write of an upload being applied whose
    /// writer built the row on its base's version and not on a head
    /// version, that base version as the head row's inherited merge base:
    /// a copy into the head that lands over a head version another writer
    /// made meanwhile, or over a base that moved, merges its text with
    /// them as concurrent edits of one row do (SPEC 11 §11.4). A frozen
    /// base's version is the one at its cut, which the writer copied.
    async fn note_inherited_merge_bases(&self, ops: &[PreparedWrite]) -> Result<(), Error> {
        let mut inherited = HashMap::new();
        for prepared in ops {
            let (row, target) = match &prepared.op {
                StagedOp::Update(_, row, _, opts) => (*row, &opts.target),
                StagedOp::Upsert(_, row, _, _, opts) => (*row, &opts.target),
                // A delete names the copied version too: a serializable one
                // is checked against it (INV-TX-20), so it is validated the
                // same way.
                StagedOp::Delete(_, row, opts) => (*row, &opts.target),
                _ => continue,
            };
            let WriteTarget::BranchView {
                head,
                base: Some(base),
            } = target
            else {
                continue;
            };
            let table = &prepared.layout.table;
            let (branch, snapshot) = match base {
                BranchViewBase::Current(branch) => (branch, None),
                BranchViewBase::Snapshot { branch, snapshot } => (branch, Some(snapshot)),
            };
            let (head_key, base_key) = (table.selector_key(head)?, table.selector_key(branch)?);
            // A row only this view writes in the commit was built on its
            // head or base row: a base named for any other branch key would
            // steer the merge to another branch's text, so it is malformed.
            let only_this_view = ops.iter().all(|other| match &other.op {
                StagedOp::Update(t, r, _, opts) if *r == row && *t == prepared.op.table() => {
                    opts.target == *target
                }
                StagedOp::Upsert(t, r, _, _, opts) if *r == row && *t == prepared.op.table() => {
                    opts.target == *target
                }
                StagedOp::Delete(t, r, opts) if *r == row && *t == prepared.op.table() => {
                    opts.target == *target
                }
                other => other.row() != Some(row) || other.table() != prepared.op.table(),
            });
            if only_this_view
                && self.merge_bases.borrow().keys().any(|(t, r, key)| {
                    *t == table.stored && *r == row && *key != head_key && *key != base_key
                })
            {
                return Err(Error::new(
                    ErrorCode::WriteRejected,
                    "a branch-view write names a base version of the row it copied that it cannot use: \
                     another row's, on another branch than the view's base, or one it may not read or this store does not hold",
                ));
            }
            let head_row = (table.stored.clone(), row, head_key);
            if head_row.2 == base_key || self.merge_bases.borrow().contains_key(&head_row) {
                continue;
            }
            let built = match snapshot {
                None => self
                    .merge_bases
                    .borrow()
                    .get(&(table.stored.clone(), row, base_key.clone()))
                    .copied(),
                Some(snapshot) => {
                    // The version the copy itself takes ([`Self::copy_on_write`]):
                    // the base's current one when the cut sees it.
                    let cut = self.resolve_snapshot(snapshot).await?;
                    self.existing_at(&table.stored, row, &base_key, Some(&cut))
                        .await?
                        .filter(|(at, _)| at.accepted())
                        .map(|(at, _)| sync::Built::Seq(at.seq))
                }
            };
            if let Some(built) = built {
                inherited.insert(head_row, (base_key, built, snapshot.is_some()));
            }
        }
        self.inherited_merge_bases.replace(inherited);
        Ok(())
    }

    /// [`Self::text_merged`]'s merge, with the write's value bound as its
    /// cell: `None` when there is nothing to merge or the merge leaves the
    /// value as sent. The fast path reads no value: whether to merge is
    /// decided first, from the row's `_base` and `_touched` alone. The write's
    /// value is bound before it is read, so a descriptor naming chunks its
    /// writer does not possess is refused (SPEC 19.4), merged or not.
    #[allow(clippy::too_many_arguments)]
    async fn text_merge(
        &self,
        table: &Table,
        row: RowUuid,
        held: Option<&[u8]>,
        key: &[u8],
        column: &crate::values::Column,
        value: &Value,
    ) -> Result<Option<(String, Sql)>, Error> {
        debug_assert!(
            !self.serializable_unit.get(),
            "a serializable write reached the text merge (INV-TX-20)"
        );
        let Some(held) = held else {
            return Ok(None);
        };
        // A clear (a NULL write) is never merged, and an edit that a clear
        // overtook stands as sent: either way the later write wins.
        if matches!(value, Value::Nullable(None)) {
            return Ok(None);
        }
        let current = async |db: &Self| -> Result<Option<String>, Error> {
            Ok(match db.cell_at(table, row, held, &column.name).await? {
                Some(current) => db.optional_text(&column.name, &current).await?,
                None => None,
            })
        };
        let earlier = self
            .as_sent
            .borrow()
            .get(&(table.stored.clone(), row, key.to_vec()))
            .and_then(|columns| columns.get(&column.stored).cloned());
        let (base, current) = match earlier {
            // Built on an earlier write of the same upload, as sent: what
            // is held when that write was left as sent.
            Some(sent) => {
                let Some(current) = current(self).await? else {
                    return Ok(None);
                };
                match sent {
                    Some((sent, _)) => (self.logical_text(&column.name, &sent).await?, current),
                    None => (current.clone(), current),
                }
            }
            None => {
                // The decision's base, read as plaintext Core reads it.
                let cell = (
                    table.stored.clone(),
                    row,
                    key.to_vec(),
                    column.stored.clone(),
                );
                let base = match self.decided_base(&cell) {
                    Some(base) => {
                        self.read_ref((&table.stored, row), &base, &column.stored)
                            .await?
                    }
                    None => return Ok(None),
                };
                let Some(base) = base else {
                    return Ok(None);
                };
                // A NULL base merges as "": additions to an empty optional
                // column are all kept, as they are over an empty string.
                let base = match column_from_sql(column, base.as_ref(), &self.chunks).await? {
                    Some(base) => self
                        .optional_text(&column.name, &base)
                        .await?
                        .unwrap_or_default(),
                    None if column.nullable() => String::new(),
                    None => return Ok(None),
                };
                let Some(current) = current(self).await? else {
                    return Ok(None);
                };
                (base, current)
            }
        };
        let cell = self
            .bind_cell(table, column, value, Cells::Authored)
            .await?;
        let incoming = self.logical_text(&column.name, value).await?;
        let format = column.merge.text_format().expect("a text strategy");
        // The column's pinned merge-function version (SPEC 4 INV-HIST-24),
        // never this build's newest: every Core merges a column alike.
        let Some(merged) = jazz_text::merge_with(
            column.merge_fn,
            format,
            &base,
            &current,
            &incoming,
            self.merge_budget.get(),
            &mut self.merge_tokens.borrow_mut(),
        )
        .map_err(|unsupported| unsupported_merge_fn(&table.name, &column.name, unsupported))?
        else {
            // Past the work budget the write stands as sent: the held
            // value's concurrent edits leave the current text (history
            // keeps them). The host is told, so it can say so.
            self.merge_fallbacks.borrow_mut().record(MergeFallback {
                table: table.name.clone(),
                row,
                column: column.name.clone(),
                bytes: base.len().max(current.len()).max(incoming.len()),
            });
            return Ok(None);
        };
        Ok((merged != incoming).then_some((merged, cell)))
    }

    /// Keep, for each row version the upload at `seq` wrote whose text
    /// merge changed a value, that version as its writer sent it (SPEC 4
    /// §4.3): in `__h` at `_clock` = minus its own `_clock` with [`STATE_AS_SENT`] set, its
    /// merged columns holding their values as sent and every other cell
    /// the version's. A later write chained on it merges over these values
    /// ([`Store::merge_base`]); no read takes it for a version.
    ///
    /// First drop the as-sent versions its sender `node` can no longer
    /// build on. Only a commit's own sender builds on it unsettled, and its
    /// commits arrive in order. Once one of them writes a row over an
    /// accepted version (or over none), every later one it sends is built
    /// on that write or a newer one, and a chain walk stops at the first
    /// accepted version: the sender's older as-sent versions of the row
    /// are dead. So a row keeps them only for its writers' current
    /// unsettled chains.
    async fn record_as_sent(
        &self,
        seq: u64,
        node: [u8; 16],
        built: &HashMap<(String, RowUuid, Vec<u8>), sync::Built>,
        rows: &[(String, RowUuid, Vec<u8>)],
    ) -> Result<(), Error> {
        for row_key @ (stored, row, key) in rows {
            if matches!(built.get(row_key), Some(sync::Built::On(_))) {
                continue;
            }
            self.exec(
                &format!(
                    "DELETE FROM {} WHERE id = ?1 AND _branch = ?2 AND _clock < 0 \
                     AND (_state & {STATE_AS_SENT}) <> 0 AND EXISTS (SELECT 1 FROM _jazz_transactions AS s \
                     JOIN _jazz_nodes AS n ON n.n = s.n WHERE s.t = -_clock AND n.node = ?3)",
                    quote(&format!("{stored}__h"))
                ),
                crate::storage::params![row.0.as_bytes().to_vec(), key, node.to_vec()],
            )
            .await.map_err(storage)?;
        }
        let as_sent = std::mem::take(&mut *self.as_sent.borrow_mut());
        for ((stored, row, key), columns) in as_sent {
            let physical_schema = self.physical();
            let Some(table) = physical_schema.tables.get(&stored) else {
                continue;
            };
            let mut values = vec![
                Sql::Blob(row.0.as_bytes().to_vec()),
                Sql::Blob(key),
                Sql::Integer(self.own_pos(seq).t()),
            ];
            let mut sent = BTreeMap::new();
            for (name, value) in columns {
                let Some((_, cell)) = value else {
                    continue;
                };
                values.push(cell);
                sent.insert(name, values.len());
            }
            if sent.is_empty() {
                continue;
            }
            let columns = self.columns_list(table);
            let cells: String = table
                .stored()
                .map(|c| match sent.get(&c.stored) {
                    Some(at) => format!(", ?{at}"),
                    None => format!(", {}", quote(&c.stored)),
                })
                .collect();
            let sql = format!(
                "INSERT INTO {} (id, _branch, _clock, _writer, _state, _base, _touched{columns}) \
                 SELECT id, _branch, -_clock, _writer, _state | {STATE_AS_SENT}, NULL, NULL{cells} FROM {} \
                 WHERE id = ?1 AND _branch = ?2 AND _clock = ?3",
                quote(&format!("{stored}__h")),
                quote(&stored),
            );
            self.exec(&sql, params_from_iter(values.iter()))
                .await
                .map_err(storage)?;
        }
        Ok(())
    }

    /// How many as-sent versions ([`STATE_AS_SENT`]) the store keeps.
    #[cfg(feature = "testing")]
    async fn as_sent_versions(&self) -> Result<u64, Error> {
        let mut count = 0;
        for stored in self.physical().tables.keys() {
            let n: i64 = self
                .conn
                .cached_row(
                    &format!(
                        "SELECT count(*) FROM {} WHERE (_state & {STATE_AS_SENT}) <> 0",
                        quote(&format!("{stored}__h"))
                    ),
                    [],
                    |r| r.get(0),
                )
                .await
                .map_err(storage)?;
            count += n as u64;
        }
        Ok(count)
    }

    /// [`Self::logical_text`] of a cell that may be NULL (`None`).
    async fn optional_text(&self, column: &str, value: &Value) -> Result<Option<String>, Error> {
        match value {
            Value::Nullable(None) => Ok(None),
            value => self.logical_text(column, value).await.map(Some),
        }
    }

    /// The whole string a text column's value holds.
    async fn logical_text(&self, column: &str, value: &Value) -> Result<String, Error> {
        match value {
            Value::String(text) => Ok(text.clone()),
            Value::Nullable(Some(value)) => Box::pin(self.logical_text(column, value)).await,
            Value::Large(large) => String::from_utf8(self.chunks.value_bytes(large).await?)
                .map_err(|_| rejected(format!("`{column}` holds a value that is not UTF-8"))),
            _ => Err(rejected(format!("`{column}` is not a string"))),
        }
    }

    /// Copy the row's current image into its history before it is
    /// superseded (history holds superseded images only).
    async fn snapshot(
        &self,
        prune: bool,
        table: &Table,
        row: RowUuid,
        key: &[u8],
        seq: u64,
    ) -> Result<(), Error> {
        let id = row.0.as_bytes().to_vec();
        let current: Option<(i64, Vec<u8>)> = self
            .conn
            .cached_row(
                &format!(
                    "SELECT _clock, _writer FROM {} WHERE id = ?1 AND _branch = ?2",
                    quote(&table.stored)
                ),
                crate::storage::params![id, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .await
            .optional()
            .map_err(storage)?;
        let Some((at, w)) = current.map(|(t, w)| (Pos::from_t(t), w)) else {
            return Ok(());
        };
        // An image written earlier in the same commit is not superseded
        // history: history holds committed images only.
        if at == self.own_pos(seq) && w == self.own_writer_at(seq) {
            return Ok(());
        }
        let columns = self.columns_list(table);
        let sql = format!(
            "INSERT INTO {} (id, _branch, _clock, _writer, _state, _base, _touched{columns}) \
             SELECT id, _branch, _clock, _writer, _state, _base, _touched{columns} FROM {} \
             WHERE id = ?1 AND _branch = ?2",
            quote(&format!("{}__h", table.stored)),
            quote(&table.stored),
        );
        self.exec(&sql, crate::storage::params![id, key])
            .await
            .map_err(storage)?;
        self.prune_history(prune, &table.stored, row, key).await
    }

    /// Whether stored table `stored` may have dropped history: some
    /// admitted version, or the owner's schema, keeps only its latest
    /// version (SPEC 4 §4.9). Reads that need history refuse such a table
    /// and its writes count as blind, even once every bundle that declared
    /// it so is rolled back: what was pruned stays pruned.
    fn latest_only(&self, stored: &str) -> bool {
        self.retention().contains(stored)
    }

    /// The stored tables that may have dropped history: those any admitted
    /// version, or the owner's schema, declares latest-only. Cached, keyed
    /// by what was admitted: a version id names its schema's content.
    fn retention(&self) -> Rc<BTreeSet<String>> {
        // By identity: a version admitted after another one's admission failed
        // leaves as many of them as the failed one did.
        let (names, admitted, owner) = (self.names(), self.admitted(), self.owner_version.get());
        if let Some((cached, set)) = &*self.retention.borrow()
            && Rc::ptr_eq(&cached.0, &names)
            && Rc::ptr_eq(&cached.1, &admitted)
            && cached.2 == owner
        {
            return set.clone();
        }
        let mut latest = (*self.retention_of(self.owner_version.get())).clone();
        latest.extend(names.skipped_latest_only().iter().cloned());
        for (version, _) in self.admitted().iter() {
            latest.extend(self.retention_of(*version).iter().cloned());
        }
        let latest = Rc::new(latest);
        *self.retention.borrow_mut() = Some(((names, admitted, owner), latest.clone()));
        latest
    }

    /// The stored tables schema `version` declares latest-only: the ones a
    /// write made under it prunes (SPEC 4 §4.9). The owner's version, and a
    /// version this store has not admitted, go by the owner's schema.
    fn retention_of(&self, version: crate::ids::SchemaVersionId) -> Rc<BTreeSet<String>> {
        if let Some(set) = self.retention_by_version.borrow().get(&version) {
            return set.clone();
        }
        let admitted = match (
            self.admitted().iter().find(|(id, _)| *id == version),
            self.names().get(&version),
        ) {
            (Some((_, jazz)), Some(names)) if version != self.owner_version.get() => Some(
                jazz.tables()
                    .iter()
                    .filter(|table| table.history == jazz_model::schema::HistoryRetention::Latest)
                    .filter_map(|table| {
                        names
                            .tables
                            .get(&table.name)
                            .map(|(stored, _)| stored.clone())
                    })
                    .collect::<BTreeSet<String>>(),
            ),
            _ => None,
        };
        let cached = admitted.is_some() || version == self.owner_version.get();
        let declared = Rc::new(admitted.unwrap_or_else(|| {
            self.owner()
                .tables
                .values()
                .filter(|table| table.latest_only)
                .map(|table| table.stored.clone())
                .collect()
        }));
        // A version's content is fixed, but one not admitted yet may be
        // later: only an admitted version's (or the owner's) is kept.
        if cached {
            self.retention_by_version
                .borrow_mut()
                .insert(version, declared.clone());
        }
        declared
    }

    /// For a latest-only table, drop the row's accepted versions in history
    /// older than its newest one there (`INV-HIST-26`). That one stays: it
    /// is the image just superseded, which keyed fanout and a commit's
    /// write checks read, or on a replica the settled image under its
    /// pending writes. Pending versions (a writer's, past every accepted
    /// `_clock`) stay. Through the history table's key, so it touches only
    /// this row.
    async fn prune_history(
        &self,
        prune: bool,
        stored: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<(), Error> {
        if !prune {
            return Ok(());
        }
        let history = quote(&format!("{stored}__h"));
        let pending = Pos::UNSETTLED.t();
        self.exec(
            &format!(
                "DELETE FROM {history} WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                 AND _clock >= 0 AND _clock < (SELECT max(_clock) FROM {history} \
                 WHERE id = ?1 AND _branch = ?2 AND _writer = X'' AND _clock BETWEEN 0 AND ?3 - 1)"
            ),
            crate::storage::params![row.0.as_bytes().to_vec(), key, pending],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// For a latest-only table whose row's current version is an accepted
    /// tombstone that authored no content ([`STATE_NO_CONTENT`]), drop
    /// every accepted version in its history too (`INV-HIST-26`). Such a
    /// tombstone holds the cells of the version it deleted, so keyed fanout
    /// reads the row's keys from it and the superseded image is a second
    /// copy of the row; no later write is built over a deleted row (a
    /// restore supersedes the tombstone). A tombstone whose commit also
    /// wrote the row (an update and a delete in one transaction, or an edit
    /// merged over a delete) holds other cells than the version it
    /// superseded, which keyed fanout still reads to find the subscriptions
    /// the row leaves: that one stays, as for any write. Pending versions
    /// stay, and a tombstone that is still pending (a replica's own delete)
    /// keeps the settled image under it, which a rejection restores.
    pub(crate) async fn prune_deleted_history(
        &self,
        prune: bool,
        stored: &str,
        row: RowUuid,
        key: &[u8],
    ) -> Result<(), Error> {
        if !prune {
            return Ok(());
        }
        let pending = Pos::UNSETTLED.t();
        self.exec(
            &format!(
                "DELETE FROM {history} WHERE id = ?1 AND _branch = ?2 AND _writer = X'' \
                 AND _clock BETWEEN 0 AND ?3 - 1 AND EXISTS (SELECT 1 FROM {current} \
                 WHERE id = ?1 AND _branch = ?2 AND _writer = X'' AND _clock BETWEEN 0 AND ?3 - 1 \
                 AND (_state & {STATE_DELETED}) <> 0 AND (_state & {STATE_NO_CONTENT}) <> 0)",
                history = quote(&format!("{stored}__h")),
                current = quote(stored),
            ),
            crate::storage::params![row.0.as_bytes().to_vec(), key, pending],
        )
        .await
        .map_err(storage)?;
        Ok(())
    }

    /// Prune the history of the latest-only rows the unit deleted
    /// ([`Self::prune_deleted_history`]). Run once the unit has passed its
    /// checks: a serializable upload's stale-base check reads the versions
    /// a delete superseded to find those its writer missed.
    pub(crate) async fn prune_unit_deletes(&self) -> Result<(), Error> {
        let deleted = std::mem::take(&mut *self.unit_deletes.borrow_mut());
        for (stored, row, key) in deleted {
            self.prune_deleted_history(true, &stored, row, &key).await?;
        }
        Ok(())
    }

    /// Copy-on-write: materialize an inherited base row into the head.
    #[allow(clippy::too_many_arguments)]
    async fn copy_on_write(
        &self,
        stamp: &Stamp,
        table: &Table,
        row: RowUuid,
        from: &[u8],
        to: &[u8],
        head_cells: &BTreeMap<String, Value>,
        at: Option<&Cut>,
        seq: u64,
    ) -> Result<(), Error> {
        self.inherited_heads
            .borrow_mut()
            .entry((table.stored.clone(), *row.0.as_bytes(), to.to_vec()))
            .or_insert_with(|| from.to_vec());
        let columns = self.columns_list(table);
        let id = row.0.as_bytes().to_vec();
        // A frozen base is copied as it was at the cut.
        let source = match at {
            None => Some(quote(&table.stored)),
            Some(cut) => match self.existing(&table.stored, row, from).await? {
                Some((current, _))
                    if cut.sees(self.current_rank(&table.stored, row, from, current).await?) =>
                {
                    Some(quote(&table.stored))
                }
                _ => self
                    .version_at(&table.stored, row, from, cut)
                    .await?
                    .map(|(version, w)| {
                        format!(
                            "(SELECT * FROM {} WHERE _clock = {} AND _writer = X'{}' AND id = ?3 \
                             AND _branch = ?4)",
                            quote(&format!("{}__h", table.stored)),
                            version.t(),
                            w.iter().map(|b| format!("{b:02x}")).collect::<String>()
                        )
                    }),
            },
        };
        let Some(source) = source else {
            return Err(rejected(format!(
                "row {row:?} did not exist in the frozen base of `{}`",
                table.name
            )));
        };
        // The copy keeps the base's deletion and authored no content.
        let sql = format!(
            "INSERT INTO {name} (id, _branch, _clock, _writer, _state{columns}) \
             SELECT id, ?1, ?2, ?5, _state | {STATE_NO_CONTENT}{columns} \
             FROM {source} WHERE id = ?3 AND _branch = ?4",
            name = quote(&table.stored),
        );
        let w = self.own_writer_at(seq);
        self.exec(
            &sql,
            crate::storage::params![to, self.own_pos(seq).t(), id, from, w],
        )
        .await
        .map_err(storage)?;
        self.set_cells(
            stamp,
            table,
            table,
            row,
            to,
            head_cells,
            Cells::Carried,
            seq,
            None,
            false,
        )
        .await
    }

    /// Write cells (and the deletion flag) into a row's current version
    /// at `seq`. `content` says whether the write authored content; a
    /// version stays a content version once any write of its commit did.
    #[allow(clippy::too_many_arguments)]
    async fn set_cells(
        &self,
        stamp: &Stamp,
        table: &Table,
        declared: &Table,
        row: RowUuid,
        key: &[u8],
        cells: &BTreeMap<String, Value>,
        source: Cells,
        seq: u64,
        deleted: Option<bool>,
        content: bool,
    ) -> Result<(), Error> {
        // Right-hand sides read the row before this update: `_clock` is still
        // the previous version's.
        // What a new version was built on is the authority's to write
        // (SPEC 4 §4.6).
        let mut values = vec![Sql::Integer(self.own_pos(seq).t())];
        let deletion = match deleted {
            Some(deleted) => {
                values.push(Sql::Integer(if deleted { STATE_DELETED } else { 0 }));
                format!("?{}", values.len())
            }
            None => format!("(_state & {STATE_DELETED})"),
        };
        // The no-content bit stays set only while no write of the commit
        // authored content.
        let no_content = if content { 0 } else { STATE_NO_CONTENT };
        values.push(Sql::Blob(self.own_writer_at(seq)));
        let mut sets = vec![
            "_clock = ?1".to_owned(),
            format!("_writer = ?{}", values.len()),
            "_base = NULL, _touched = NULL".to_owned(),
            format!(
                "_state = (CASE WHEN _clock = ?1 THEN _state & {no_content} ELSE {no_content} END) \
                 | {deletion} | (_state & {STATE_HISTORY_DROPPED})"
            ),
        ];
        for (name, value) in cells {
            let cell = match table.column(name) {
                Some(column) => {
                    self.bind_cell(
                        table,
                        declared.by_stored_column(&column.stored).unwrap_or(column),
                        value,
                        source,
                    )
                    .await?
                }
                None => Self::bind_value(value)?,
            };
            values.push(cell);
            sets.push(format!(
                "{} = ?{}",
                quote(table.stored_name(name)),
                values.len()
            ));
        }
        for (name, value) in stamp.updated() {
            values.push(value);
            sets.push(format!("{} = ?{}", quote(name), values.len()));
        }
        values.push(Sql::Blob(row.0.as_bytes().to_vec()));
        values.push(Sql::Blob(key.to_vec()));
        let sql = format!(
            "UPDATE {} SET {} WHERE id = ?{} AND _branch = ?{}",
            quote(&table.stored),
            sets.join(", "),
            values.len() - 1,
            values.len()
        );
        self.exec(&sql, params_from_iter(values.iter()))
            .await
            .map_err(storage)?;
        self.changed
            .borrow_mut()
            .push((table.stored.clone(), row, key.to_vec()));
        Ok(())
    }

    /// The writer of a version commit `seq` writes: none for an accepted one.
    fn own_writer_at(&self, seq: u64) -> Vec<u8> {
        if self.own_pos(seq).accepted() {
            Vec::new()
        } else {
            self.own_writer(seq)
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert(
        &self,
        stamp: &Stamp,
        write: &WriteTable,
        mut cells: BTreeMap<String, Value>,
        source: Cells,
        row_id: Option<RowUuid>,
        target: &Target,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        let table = &write.table;
        let table_name = &write.source.name;
        self.validate_write_cells(write, &cells)?;
        // `__e2ee_merge_resolutions` takes Core's rows and sessions'
        // resolutions under R20, never under an application policy.
        let merge = self
            .admit_merge_insert(write, &cells, stamp, who.clone(), seq)
            .await?;
        if let Target::Exact(selector) | Target::View { head: selector, .. } = target
            && !table.branch_by.is_empty()
        {
            for (column, value) in table.selector_cells(selector)? {
                match cells.get(&column) {
                    Some(given) if *given != value => {
                        return Err(rejected(format!(
                            "`{table_name}.{column}` disagrees with the branch target"
                        )));
                    }
                    _ => {
                        cells.insert(column, value);
                    }
                }
            }
        }
        // A replicated insert from a version without a branch column keys
        // its row by that column's immutable default (INV-BVIEW-19).
        if write.stored_names {
            for column in &table.branch_by {
                if !cells.contains_key(column)
                    && let Some(default) = table.column(column).and_then(|c| c.default.clone())
                {
                    cells.insert(column.clone(), default);
                }
            }
        }
        let key = table.row_branch_key(&cells);
        let row = row_id.unwrap_or_else(|| self.ids.borrow_mut().next_row_id());
        let cells = self.merged_cells(table, row, None, None, cells).await?;
        self.refuse_withheld(table, row, &key).await?;
        match self.existing_state(&table.stored, row, &key).await? {
            Some((_, true, true)) => return Err(row_erased(&table_name.to_string(), row)),
            Some((_, true, false)) => return Err(row_already_deleted(row)),
            Some((_, false, _)) => return Err(row_already_exists(row)),
            None => {}
        }
        // Most stores have no lens cells; the owner's version is cached
        // (hashing a schema per insert would dominate a large batch's replay).
        let (copies, dropped) = if !self.names().has_lens_cells() {
            Default::default()
        } else if write.stored_names {
            let copies = self
                .names()
                .stored_copies(&table.stored, |column| cells.contains_key(column));
            (copies, Vec::new())
        } else {
            let version = write.version;
            self.names().lens_cells(&version, table)
        };
        let mut names = vec![
            "id".to_owned(),
            "_branch".to_owned(),
            "_clock".to_owned(),
            "_writer".to_owned(),
        ];
        let mut values = vec![
            Sql::Blob(row.0.as_bytes().to_vec()),
            Sql::Blob(key.clone()),
            Sql::Integer(self.own_pos(seq).t()),
            Sql::Blob(self.own_writer_at(seq)),
        ];
        for column in &table.columns {
            let given = match (cells.get(&column.name), &column.default) {
                (Some(value), _) => Some((value, source)),
                // A replicated insert names every column its writer's
                // version declares, and the backwards defaults of columns
                // its lineage dropped: one it leaves out, a later version
                // added, so the stored column's own default or a copy fills
                // it. Only a required column nothing fills is refused.
                (None, default)
                    if write.stored_names
                        && (default.is_some()
                            || column.nullable()
                            || copies.iter().any(|(_, copy)| *copy == column.stored)) =>
                {
                    continue;
                }
                (None, Some(default)) => Some((default, Cells::Authored)),
                (None, None) if write.may_omit(column) => None,
                (None, None) => {
                    return Err(missing_required(
                        table_name,
                        write.column_name(&column.stored),
                    ));
                }
            };
            let value = match given {
                Some((value, cells)) => {
                    self.bind_cell(
                        table,
                        write
                            .source
                            .by_stored_column(&column.stored)
                            .unwrap_or(column),
                        value,
                        cells,
                    )
                    .await?
                }
                None => Sql::Null,
            };
            for (_, copy) in copies.iter().filter(|(c, _)| *c == column.name) {
                names.push(quote(copy));
                // An enum copy's tags are its own.
                values.push(match given {
                    Some((given, _)) if column.is_enum() => {
                        self.enum_value_cell(&table.stored, copy, given).await?
                    }
                    _ => value.clone(),
                });
            }
            names.push(quote(&column.stored));
            values.push(value);
        }
        for (stored, default) in dropped {
            let default = self.enum_cell(&table.stored, &stored, default).await?;
            names.push(quote(&stored));
            values.push(default);
        }
        // An enum column this version leaves out whose `DEFAULT` tag is
        // stale takes its default by name.
        for (stored, default) in self.names().enum_defaults(&table.stored) {
            if names.contains(&quote(&stored)) {
                continue;
            }
            let default = self
                .enum_value_cell(&table.stored, &stored, &Value::String(default))
                .await?;
            names.push(quote(&stored));
            values.push(default);
        }
        // The update stamp stays NULL until the row is updated.
        for (name, value) in stamp.created() {
            names.push(quote(name));
            values.push(value);
        }
        let placeholders: Vec<String> = (1..=values.len()).map(|i| format!("?{i}")).collect();
        let sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quote(&table.stored),
            names.join(", "),
            placeholders.join(", ")
        );
        self.exec(&sql, params_from_iter(values.iter()))
            .await
            .map_err(storage)?;
        self.changed
            .borrow_mut()
            .push((table.stored.clone(), row, key.clone()));
        // The row had no version, the unit's own writes included: a fresh
        // insert.
        self.note_unit_insert(table, row, &key);
        if merge == text_resolutions::MergeInsert::Resolution {
            #[cfg(debug_assertions)]
            self.assert_one_resolution(&cells).await?;
        } else if let Some(author) = self.checked(&who) {
            self.write_check(
                &write.policies,
                &write.source,
                row,
                &key,
                &author,
                WriteCheck::Insert,
                seq,
            )
            .await?;
        } else {
            self.note_trusted(table, row);
        }
        Ok(WriteHandle {
            row,
            seq: self.own_pos(seq),
            tx: seq,
        })
    }

    /// The session a write's operation policies (USING, WITH CHECK,
    /// INSERT, DELETE) are checked as here: a trusted session's, at the
    /// authority. A replica leaves them to the authority on upload: it may
    /// lack rows those policies read (hidden from it).
    /// Undo a transaction handle's overlay, if one is applied.
    fn settle_overlay(&self) {
        let Some(overlay) = self.overlay.take() else {
            return;
        };
        self.changed.borrow_mut().truncate(overlay.mark);
        self.conn
            .end_savepoint("overlay", false)
            .expect("rolling back a transaction overlay");
        self.start_unit_heads();
    }

    fn checked(&self, who: &Who) -> Option<Principal> {
        match who {
            Who::Session(principal) if self.client().is_none() => Some(principal.clone()),
            _ => None,
        }
    }

    /// The refusal of a write to a deleted row. At the authority, a session
    /// that may read the row is told it is deleted, and one that may not is
    /// told what it is told for a missing row, so a tombstone reveals no
    /// more than a live row does. A replica evaluates no policy for a
    /// session's write, so it gives every session the missing row's answer.
    async fn refuse_deleted(
        &self,
        active_schema: &Rc<Schema>,
        table: &Table,
        row: RowUuid,
        tombstone: Tombstone<'_>,
        who: &Who,
        verb: &str,
    ) -> Result<Error, Error> {
        let Tombstone { key, erased } = tombstone;
        if let Who::Session(author) = who
            && (self.client().is_some()
                || !self
                    .check(active_schema, table, row, key, author, Operation::Select)
                    .await?)
        {
            return Ok(if verb == "DELETE" {
                delete_denied(&table.name)
            } else {
                unreadable_target(verb, &table.name)
            });
        }
        if erased {
            return Ok(row_erased(&table.name.to_string(), row));
        }
        Ok(row_already_deleted(row))
    }

    /// Read-for-write (SPEC 7, INV-RLS-20): a session may update or upsert
    /// only a row it may read, and omitted cells must not be merged blind.
    /// Only the authority decides it, with the other write policies. A
    /// replica acting for a session (a backend's request) stages the write
    /// and its waits report the authority's refusal: the replica may lack
    /// the rows that grant access (a fresh process has loaded none).
    /// Until the authority answers, the staged version is judged by the
    /// read policy like any other: a patch of a column the policy reads,
    /// on a hidden row, can show the row's other cells to a read that
    /// includes pending versions, the writer's or another session's that
    /// the patch names (`owner = carol`). Those are `LocalFirst` and
    /// `LocalOnly` reads, and every read inside an open transaction, which
    /// sees its own staged writes whatever its tier. A `Remote` read
    /// outside a transaction leaves pending versions out (it is
    /// settled-only on a replica), so it shows only accepted rows under
    /// their own policy; that is a backend's default read.
    async fn authorize_patch(
        &self,
        write: &WriteTable,
        row: RowUuid,
        key: &[u8],
        who: &Who,
        verb: &str,
        seq: u64,
    ) -> Result<(), Error> {
        let active_schema = &write.policies;
        let table = &write.source;
        let Some(author) = self.checked(who) else {
            return Ok(());
        };
        let readable = self
            .holds_on_acted_row(active_schema, table, row, key, seq, |ctx| {
                ctx.operation_policy(table, Operation::Select, "a", &self.session_of(&author))
            })
            .await?;
        if !match readable {
            Some(allowed) => allowed,
            None => {
                self.check(active_schema, table, row, key, &author, Operation::Select)
                    .await?
            }
        } {
            return Err(unreadable_target(verb, &table.name));
        }
        let using = table.policies.update.using.as_ref();
        let usable = self
            .holds_on_acted_row(active_schema, table, row, key, seq, |ctx| {
                ctx.policy_clause(using, table, "a", &self.session_of(&author))
            })
            .await?;
        if !match usable {
            Some(allowed) => allowed,
            None => {
                self.check_clause(active_schema, table, row, key, &author, using)
                    .await?
            }
        } {
            return Err(denied(format_args!(
                "{verb} policy (USING) denied the target row in `{}`",
                table.name
            )));
        }
        Ok(())
    }

    /// An update, or with `created` an upsert, which gives the columns
    /// `cells` leaves out `created`'s values if it creates the row.
    #[allow(clippy::too_many_arguments)]
    async fn patch(
        &self,
        prune: bool,
        stamp: &Stamp,
        write: &WriteTable,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        created: Option<BTreeMap<String, Value>>,
        target: &Target,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        let upsert = created.is_some();
        let created = created.unwrap_or_default();
        let verb = if upsert { "UPSERT" } else { "UPDATE" };
        let table = &write.table;
        let table_name = &write.source.name;
        self.validate_write_cells(write, &cells)?;
        let located = self.locate(table, row, target).await?;
        // An erased row is never written again, merged edits and upserts
        // included (SPEC 4 §4.11).
        if let Located::Row {
            deleted: true,
            purged: true,
            key,
            ..
        } = &located
        {
            return Err(self
                .refuse_deleted(
                    &write.policies,
                    &write.source,
                    row,
                    Tombstone { key, erased: true },
                    &who,
                    verb,
                )
                .await?);
        }
        // A system table's rows are never updated, by any writer: the
        // system, trusted backends and sessions alike, before any policy.
        if jazz_model::schema::is_system_table(table_name)
            && !(upsert && matches!(located, Located::Absent { .. }))
        {
            return Err(system_row_immutable(table_name, "updated"));
        }
        // A row's branch columns are its branch key: a write cannot move it
        // to another branch.
        if let Located::Row { key, .. } | Located::Inherited { to: key, .. } = &located
            && table
                .branch_by
                .iter()
                .any(|column| cells.contains_key(column))
            && table.branch_key_after(key, &cells) != *key
        {
            return Err(branch_move());
        }
        // An upsert over a row this commit deleted writes it anew: it is
        // checked as the insert it is, not as an update of the deleted row.
        let mut reinserted = false;
        let key = match located {
            Located::Absent { cells: branch, .. } if upsert => {
                let mut cells = cells;
                cells.extend(branch);
                for (column, value) in created {
                    cells.entry(column).or_insert(value);
                }
                return self
                    .insert(
                        stamp,
                        write,
                        cells,
                        Cells::Authored,
                        Some(row),
                        &Target::Root,
                        who,
                        seq,
                    )
                    .await;
            }
            // An update stages against the row's current cells, so a
            // replica must hold it. Saying so discloses nothing: the answer
            // is the same whether or not the row exists elsewhere.
            Located::Absent { .. } if self.client().is_some() => {
                return Err(update_target_not_loaded(verb, table_name, row));
            }
            // A session is told what it is told for a row it may not read,
            // so a write doesn't reveal whether a hidden row exists.
            Located::Absent { .. } if !upsert && self.checked(&who).is_some() => {
                return Err(unreadable_target(verb, table_name));
            }
            Located::Absent { .. } if !upsert => {
                return Err(rejected(format!(
                    "{verb} target {} does not exist in `{table_name}`",
                    row.0
                )));
            }
            // A deleted row's id stays reserved: only a restore revives it.
            // A delete staged earlier in this transaction is no tombstone
            // yet, so an upsert replaces it. A merged edit (made over an
            // image older than the delete) applies to the row's content and
            // leaves it deleted (SPEC 4, INV-HIST-8).
            Located::Row {
                deleted: true,
                seq: current,
                key,
                purged,
            } if !self.merging.get() && (!upsert || current != self.own_pos(seq)) => {
                return Err(self
                    .refuse_deleted(
                        &write.policies,
                        &write.source,
                        row,
                        Tombstone {
                            key: &key,
                            erased: purged,
                        },
                        &who,
                        verb,
                    )
                    .await?);
            }
            Located::Row {
                key,
                seq: current,
                deleted,
                ..
            } => {
                let mut cells = cells;
                let staged_tombstone = deleted && upsert && current == self.own_pos(seq);
                if staged_tombstone {
                    // Every column is written, as by an insert: nothing
                    // of the deleted version carries over.
                    reinserted = true;
                    for (column, value) in created {
                        cells.entry(column).or_insert(value);
                    }
                    for column in &table.columns {
                        // Branch columns are the row's key and stay.
                        if cells.contains_key(&column.name)
                            || table.branch_by.contains(&column.name)
                        {
                            continue;
                        }
                        let value = match &column.default {
                            Some(default) => default.clone(),
                            None if write.may_omit(column) => Value::Nullable(None),
                            None => {
                                return Err(missing_required(
                                    table_name,
                                    write.column_name(&column.stored),
                                ));
                            }
                        };
                        cells.insert(column.name.clone(), value);
                    }
                } else {
                    self.authorize_patch(write, row, &key, &who, verb, seq)
                        .await?;
                }
                if cells.is_empty() && !staged_tombstone {
                    return Ok(WriteHandle {
                        row,
                        seq: current,
                        tx: self.own_seq_at((current, None)).unwrap_or(current.seq),
                    });
                }
                let held = (!staged_tombstone).then_some(&key[..]);
                let cells = self
                    .merged_cells(table, row, held, Some((&key, seq)), cells)
                    .await?;
                self.snapshot(prune, table, row, &key, seq).await?;
                // An upsert over a tombstone replaces it.
                self.set_cells(
                    stamp,
                    table,
                    &write.source,
                    row,
                    &key,
                    &cells,
                    Cells::Authored,
                    seq,
                    staged_tombstone.then_some(false),
                    true,
                )
                .await?;
                key
            }
            Located::Inherited {
                from,
                to,
                head_cells,
                at,
            } => {
                self.authorize_patch(write, row, &from, &who, verb, seq)
                    .await?;
                let cells = self
                    .merged_cells(table, row, Some(&from), Some((&to, seq)), cells)
                    .await?;
                self.note_copy(table, row, (&from, &to), at.as_ref(), &cells, seq)
                    .await?;
                self.copy_on_write(stamp, table, row, &from, &to, &head_cells, at.as_ref(), seq)
                    .await?;
                self.set_cells(
                    stamp,
                    table,
                    &write.source,
                    row,
                    &to,
                    &cells,
                    Cells::Authored,
                    seq,
                    None,
                    true,
                )
                .await?;
                to
            }
            Located::Absent { .. } => unreachable!("absent upserts insert"),
        };
        // An upsert over a tombstone inserts afresh only a row that had no
        // version before the unit (one the unit inserted and deleted): over
        // an earlier row it brings that row back, as a restore does.
        if reinserted
            && self.deferred.borrow().is_some()
            && !self.existed_before(table, row, &key, seq).await?
        {
            self.note_unit_insert(table, row, &key);
        }
        // The new row is checked on the evidence SPEC 7 gives a WITH CHECK
        // ([`Store::write_check`]): a same-table EXISTS compares the new row
        // with the old one, not with itself.
        if let Some(author) = self.checked(&who) {
            self.write_check(
                &write.policies,
                &write.source,
                row,
                &key,
                &author,
                if reinserted {
                    WriteCheck::Insert
                } else {
                    WriteCheck::WithCheck { upsert }
                },
                seq,
            )
            .await?;
        } else {
            self.note_trusted(table, row);
        }
        Ok(WriteHandle {
            row,
            seq: self.own_pos(seq),
            tx: seq,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn update(
        &self,
        prune: bool,
        stamp: &Stamp,
        write: &WriteTable,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        target: &Target,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        self.patch(prune, stamp, write, row, cells, None, target, who, seq)
            .await
    }

    /// Upsert `cells` into `row`; if it creates the row, `created` fills
    /// the columns `cells` leaves out (a replicated upsert's writer's
    /// defaults, see `upload_op`).
    #[allow(clippy::too_many_arguments)]
    async fn upsert(
        &self,
        prune: bool,
        stamp: &Stamp,
        write: &WriteTable,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        created: BTreeMap<String, Value>,
        target: &Target,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        self.patch(
            prune,
            stamp,
            write,
            row,
            cells,
            Some(created),
            target,
            who,
            seq,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn delete(
        &self,
        prune: bool,
        stamp: &Stamp,
        write: &WriteTable,
        row: RowUuid,
        target: &Target,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        use jazz_model::schema::{MEMBERS_TABLE, SPACE_DELIVERIES_TABLE, SPACE_SUCCESSORS_TABLE};
        let table = &write.table;
        let table_name = &write.source.name;
        // A system table's rows are never deleted by any writer, except
        // member rows, which policies govern, and key deliveries under a
        // system policies version that derives a DELETE rule for them (the
        // first release's is `false`). A replica evaluates no policy and
        // its schema carries none, so it leaves a delivery's delete to the
        // authority, which decides by the session's bundle. The table may
        // be named by its stored name (a client's upload), so compare the
        // owner's name.
        let names = self.names();
        let logical = Self::logical_table_name(&names, table);
        if jazz_model::schema::is_system_table(table_name) {
            let deletable = logical == MEMBERS_TABLE
                || (logical == SPACE_DELIVERIES_TABLE
                    && (self.client().is_some() || derives_delete(&write.policies, &write.source)));
            if !deletable {
                return Err(system_row_immutable(table_name, "deleted"));
            }
        }
        // Beside a delivery's policy, core checks its recipient: the
        // delivery is superseded (E2EE protocol R1).
        let superseded = if logical == SPACE_DELIVERIES_TABLE {
            Some((
                Self::system_table(&names, &write.policies, SPACE_SUCCESSORS_TABLE)?,
                Self::system_table(&names, &write.policies, MEMBERS_TABLE)?,
            ))
        } else {
            None
        };
        // A delete by row id reads no user data (SPEC 7): its DELETE policy
        // alone decides, so a write-only principal may delete.
        let check = async |inner: &Self, key: &[u8]| -> Result<(), Error> {
            if let Some(author) = inner.checked(&who) {
                let allowed = inner
                    .holds_on_acted_row(&write.policies, &write.source, row, key, seq, |ctx| {
                        ctx.operation_policy(
                            &write.source,
                            Operation::Delete,
                            "a",
                            &inner.session_of(&author),
                        )
                    })
                    .await?;
                let mut allowed = match allowed {
                    Some(allowed) => allowed,
                    None => {
                        inner
                            .check(
                                &write.policies,
                                &write.source,
                                row,
                                key,
                                &author,
                                Operation::Delete,
                            )
                            .await?
                    }
                };
                if allowed && let Some((successors, members)) = superseded {
                    let (key, cut) = match inner.acted_row_cut(&write.source, row, key, seq).await?
                    {
                        Some((key, cut)) => (key, Some(cut)),
                        None => (key.to_vec(), None),
                    };
                    allowed = inner
                        .delivery_superseded(
                            &write.policies,
                            &write.source,
                            successors,
                            members,
                            row,
                            &key,
                            cut,
                        )
                        .await?;
                }
                if !allowed {
                    return Err(delete_denied(table_name));
                }
            }
            Ok(())
        };
        let located = self.locate(table, row, target).await?;
        // A merged delete of an erased row is refused too: it is never
        // written again (SPEC 4 §4.11).
        if let Located::Row {
            deleted: true,
            purged: true,
            key,
            ..
        } = &located
        {
            return Err(self
                .refuse_deleted(
                    &write.policies,
                    &write.source,
                    row,
                    Tombstone { key, erased: true },
                    &who,
                    "DELETE",
                )
                .await?);
        }
        match located {
            Located::Row {
                key,
                deleted: false,
                ..
            } => {
                check(self, &key).await?;
                self.snapshot(prune, table, row, &key, seq).await?;
                self.set_cells(
                    stamp,
                    table,
                    &write.source,
                    row,
                    &key,
                    &BTreeMap::new(),
                    Cells::Authored,
                    seq,
                    Some(true),
                    false,
                )
                .await?;
                if prune {
                    self.unit_deletes
                        .borrow_mut()
                        .push((table.stored.clone(), row, key.clone()));
                }
            }
            // Deleting an inherited row is a head register: a head tombstone
            // that masks the base row.
            Located::Inherited {
                from,
                to,
                head_cells,
                at,
            } => {
                check(self, &from).await?;
                // The tombstone carries the base version's cells as stored:
                // an encrypted text cell whose origin there is a mark keeps
                // it through a copy row (E2EE §5.7, "Inherited cells").
                self.note_copy(table, row, (&from, &to), at.as_ref(), &BTreeMap::new(), seq)
                    .await?;
                self.copy_on_write(stamp, table, row, &from, &to, &head_cells, at.as_ref(), seq)
                    .await?;
                self.set_cells(
                    stamp,
                    table,
                    &write.source,
                    row,
                    &to,
                    &BTreeMap::new(),
                    Cells::Authored,
                    seq,
                    Some(true),
                    false,
                )
                .await?;
            }
            // As for a patch: a replica leaves an unknown row to the authority.
            Located::Absent { .. } if self.client().is_some() => {}
            // A merged delete of a deleted row changes nothing: concurrent
            // deletes of one row all apply.
            Located::Row { deleted: true, .. } if self.merging.get() => {}
            Located::Row {
                deleted: true,
                key,
                purged,
                ..
            } => {
                return Err(self
                    .refuse_deleted(
                        &write.policies,
                        &write.source,
                        row,
                        Tombstone {
                            key: &key,
                            erased: purged,
                        },
                        &who,
                        "DELETE",
                    )
                    .await?);
            }
            // As for an update: a session can't tell a missing row from one
            // its DELETE policy refuses.
            _ if self.checked(&who).is_some() => return Err(delete_denied(table_name)),
            _ => {
                return Err(rejected(format!(
                    "DELETE target {} does not exist in `{table_name}`",
                    row.0
                )));
            }
        }
        Ok(WriteHandle {
            row,
            seq: self.own_pos(seq),
            tx: seq,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn restore(
        &self,
        prune: bool,
        stamp: &Stamp,
        write: &WriteTable,
        row: RowUuid,
        content: Option<BTreeMap<String, Value>>,
        source: Cells,
        target: &Target,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        let table = &write.table;
        let table_name = &write.source.name;
        // A system row is never updated, so a deleted one is not restored
        // either, with content or without: a restore writes the row back.
        if jazz_model::schema::is_system_table(table_name) {
            return Err(system_row_immutable(table_name, "restored"));
        }
        let (key, purged) = match self.locate(table, row, target).await? {
            Located::Row {
                key,
                deleted: true,
                purged,
                ..
            } => (key, purged),
            // As for an update: a replica must hold the row to restore it,
            // and saying so discloses nothing.
            Located::Absent { .. } if self.client().is_some() => {
                return Err(update_target_not_loaded("RESTORE", table_name, row));
            }
            Located::Absent { .. } => {
                return Err(rejected(format!(
                    "RESTORE target {} does not exist in `{table_name}`",
                    row.0
                )));
            }
            Located::Row { .. } | Located::Inherited { .. } => return Err(row_not_deleted(row)),
        };
        // An erased row is never revived (SPEC 4 §4.11).
        if purged {
            return Err(self
                .refuse_deleted(
                    &write.policies,
                    &write.source,
                    row,
                    Tombstone {
                        key: &key,
                        erased: true,
                    },
                    &who,
                    "RESTORE",
                )
                .await?);
        }
        self.snapshot(prune, table, row, &key, seq).await?;
        let mut cells = BTreeMap::new();
        if let Some(content) = &content {
            self.validate_write_cells(write, content)?;
            for column in &table.columns {
                if table.branch_by.contains(&column.name) {
                    continue;
                }
                // Restored content is a whole row: omitted columns take
                // their defaults, as on insert.
                let value = match (content.get(&column.name), &column.default) {
                    (Some(value), _) => value.clone(),
                    (None, Some(default)) => default.clone(),
                    (None, None) if write.may_omit(column) => Value::Nullable(None),
                    (None, None) => {
                        return Err(missing_required(
                            table_name,
                            write.column_name(&column.stored),
                        ));
                    }
                };
                cells.insert(column.name.clone(), value);
            }
            // A replacement can satisfy the new row's policy even when the
            // tombstone belongs to another tenant on this same authority.
            // Branch columns stay in the exact target and are omitted from
            // the update. Check them too if explicitly supplied.
            if let Some(name) = &table.partition_key
                && let Some(proposed) = cells.get(name).or_else(|| content.get(name))
            {
                let column = table
                    .column(name)
                    .ok_or_else(|| rejected("Unknown partition column"))?;
                let original = self.stored_cell(table, row, &key, column).await?;
                if !matches!((original, proposed),
                    (Some(Sql::Blob(bytes)), Value::Uuid(id)) if bytes == id.as_bytes()
                ) {
                    return Err(rejected("RESTORE cannot change the partition key"));
                }
            }
        }
        self.set_cells(
            stamp,
            table,
            &write.source,
            row,
            &key,
            &cells,
            source,
            seq,
            Some(false),
            content.is_some(),
        )
        .await?;
        // A restore writes an existing row back: the UPDATE policy decides.
        if let Some(author) = self.checked(&who) {
            self.write_check(
                &write.policies,
                &write.source,
                row,
                &key,
                &author,
                WriteCheck::Restore,
                seq,
            )
            .await?;
        } else {
            self.note_trusted(table, row);
        }
        Ok(WriteHandle {
            row,
            seq: self.own_pos(seq),
            tx: seq,
        })
    }
}

/// See [`Store::inherited_heads`].
type InheritedHeads = HashMap<(String, [u8; 16], Vec<u8>), Vec<u8>>;

/// A write's own policy check, deferred to the end of its unit.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteCheck {
    /// The INSERT policy on the new row.
    Insert,
    /// The UPDATE (or UPSERT) WITH CHECK on the new row.
    WithCheck { upsert: bool },
    /// The UPDATE policy on a restored row.
    Restore,
}

#[derive(Clone)]
struct DeferredCheck {
    /// The schema the write was made through, which names its table.
    schema: Rc<Schema>,
    table: String,
    row: RowUuid,
    key: Vec<u8>,
    author: Principal,
    check: WriteCheck,
    /// Whether the write replaces content its row had before the unit: an
    /// update, or an insert or restore over a row the unit deleted first.
    /// A write that only adds a row to what policies read does not.
    replaces: bool,
}

impl WriteCheck {
    fn kind(&self) -> u8 {
        match self {
            WriteCheck::Insert => 0,
            WriteCheck::WithCheck { .. } => 1,
            WriteCheck::Restore => 2,
        }
    }
}

/// The most rows of its own writes a unit's write checks may read, summed
/// over every check (SPEC 7): past it, the unit is rejected as not
/// supported yet instead of being decided at unbounded cost.
const WRITE_CHECK_EVIDENCE_BUDGET: usize = 262_144;

/// What of a write check's overlay its policy read.
struct OverlayRead {
    /// Grounded rows bound into the check (see [`Ctx::overlaid_rows`]).
    rows: usize,
    /// Stored tables read through the overlay.
    tables: BTreeSet<String>,
}

/// The rows of its own writes a unit's write checks have read so far.
#[derive(Default)]
struct EvidenceBudget {
    read: usize,
}

impl EvidenceBudget {
    fn charge(&mut self, rows: usize) -> Result<(), Error> {
        self.read = self.read.saturating_add(rows);
        if self.read > WRITE_CHECK_EVIDENCE_BUDGET {
            return Err(rejected(format!(
                "Reading more than {WRITE_CHECK_EVIDENCE_BUDGET} rows of a transaction's own \
                 writes in its write-policy checks is not supported yet"
            )));
        }
        Ok(())
    }
}

fn write_check_denied(check: &DeferredCheck) -> Error {
    match check.check {
        WriteCheck::Insert => denied(format_args!(
            "INSERT policy denied the new row in `{}`",
            check.table
        )),
        WriteCheck::WithCheck { upsert } => denied(format_args!(
            "{} policy (WITH CHECK) denied the new row in `{}`",
            if upsert { "UPSERT" } else { "UPDATE" },
            check.table
        )),
        WriteCheck::Restore => denied(format_args!(
            "RESTORE policy denied the restored row in `{}`",
            check.table
        )),
    }
}

/// Whether `policy` (of `table`) can only go from denied to allowed as rows
/// are added to the tables it reads. A `NOT` over anything that reads rows
/// is non-monotone, as is a relation that can drop rows when others appear
/// (a left join, an offset or a limit). Inherited policies are followed; a
/// cycle adds nothing new.
fn policy_is_monotone(
    schema: &Schema,
    table: &Table,
    policy: &PolicyExpr,
    seen: &mut BTreeSet<(String, u8)>,
) -> bool {
    let inherited = |schema: &Schema,
                     target: Option<&Table>,
                     operation: Operation,
                     seen: &mut BTreeSet<(String, u8)>| {
        let Some(target) = target else {
            return true;
        };
        if !seen.insert((target.name.clone(), operation as u8)) {
            return true;
        }
        target
            .policy(operation)
            .is_none_or(|policy| policy_is_monotone(schema, target, policy, seen))
    };
    match policy {
        PolicyExpr::Not(inner) => !policy_reads_other_rows(inner),
        PolicyExpr::And(parts) | PolicyExpr::Or(parts) => parts
            .iter()
            .all(|part| policy_is_monotone(schema, table, part, seen)),
        PolicyExpr::Exists {
            table: target,
            condition,
        } => {
            let target = schema.tables.get(target).unwrap_or(table);
            policy_is_monotone(schema, target, condition, seen)
        }
        PolicyExpr::ExistsRel { rel } => relation_is_monotone(rel),
        PolicyExpr::Inherits {
            operation,
            via_column,
            ..
        } => {
            let target = table
                .references
                .get(via_column)
                .and_then(|name| schema.tables.get(name));
            inherited(schema, target, *operation, seen)
        }
        PolicyExpr::InheritsReferencing {
            operation,
            source_table,
            ..
        } => inherited(schema, schema.tables.get(source_table), *operation, seen),
        // The candidate row's policies can take a pass away as rows change
        // (a member row removed, the row itself updated): keep the full
        // post-state pass.
        PolicyExpr::InheritsFrom { .. } => false,
        _ => true,
    }
}

fn relation_is_monotone(rel: &crate::query::RelationExpr) -> bool {
    use crate::query::{RelationExpr, RelationJoinKind};
    match rel {
        RelationExpr::TableScan { .. } => true,
        RelationExpr::Filter { input, .. }
        | RelationExpr::Project { input, .. }
        | RelationExpr::Distinct { input, .. }
        | RelationExpr::OrderBy { input, .. } => relation_is_monotone(input),
        RelationExpr::Union { inputs } => inputs.iter().all(|arm| relation_is_monotone(&arm.input)),
        RelationExpr::Join {
            left,
            right,
            join_kind,
            ..
        } => {
            matches!(join_kind, RelationJoinKind::Inner)
                && relation_is_monotone(left)
                && relation_is_monotone(right)
        }
        RelationExpr::Gather { seed, step, .. } => {
            relation_is_monotone(seed) && relation_is_monotone(step)
        }
        RelationExpr::Offset { .. } | RelationExpr::Limit { .. } => false,
    }
}

/// [`Store::inherited_merge_bases`]: per head row, the base row's branch
/// key, the version of it the write was built on, and whether the base is
/// frozen.
type InheritedMergeBases = HashMap<(String, RowUuid, Vec<u8>), (Vec<u8>, sync::Built, bool)>;

/// Where a text merge's base comes from.
enum MergeSource {
    /// The writer's chain of versions of the written row (SPEC 4 §4.6).
    Chain(sync::Built),
    /// The version of the base row, by its branch key (`from`), that a
    /// branch-view write copied into the head (SPEC 11 §11.4); `frozen` when
    /// the view's base is a snapshot.
    Inherited {
        from: Vec<u8>,
        built: sync::Built,
        frozen: bool,
    },
}

/// Which branch a write addresses.
enum Target {
    Root,
    Exact(BranchSelector),
    View {
        head: BranchSelector,
        base: Option<BranchSelector>,
        /// A frozen base's cut.
        at: Option<Cut>,
    },
}

impl Target {
    fn exact(target: &ExactWriteTarget) -> Self {
        match target {
            ExactWriteTarget::Root => Self::Root,
            ExactWriteTarget::Branch(branch) => Self::Exact(branch.clone()),
        }
    }

    async fn of<Driver: SqlConnection + Send>(
        target: &WriteTarget,
        inner: &Store<Driver>,
    ) -> Result<Self, Error> {
        Ok(match target {
            WriteTarget::Root => Self::Root,
            WriteTarget::BranchView { head, base } => {
                let (base, at) = match base {
                    None => (None, None),
                    Some(BranchViewBase::Current(base)) => (Some(base.clone()), None),
                    Some(BranchViewBase::Snapshot { branch, snapshot }) => (
                        Some(branch.clone()),
                        Some(inner.resolve_snapshot(snapshot).await?),
                    ),
                };
                Self::View {
                    head: head.clone(),
                    base,
                    at,
                }
            }
        })
    }
}

/// Where a patch-style write lands.
enum Located {
    Row {
        key: Vec<u8>,
        seq: Pos,
        deleted: bool,
        /// Its current version is an erasure's tombstone (SPEC 4 §4.11).
        purged: bool,
    },
    Inherited {
        from: Vec<u8>,
        to: Vec<u8>,
        head_cells: BTreeMap<String, Value>,
        /// A frozen base's cut.
        at: Option<Cut>,
    },
    Absent {
        cells: BTreeMap<String, Value>,
    },
}

/// A deleted row a write found: its branch key and whether it is erased
/// (its current version is an erasure's tombstone, SPEC 4 §4.11).
#[derive(Clone, Copy)]
struct Tombstone<'a> {
    key: &'a [u8],
    erased: bool,
}

/// A write's resolved layout, source diagnostics and authorization. It is
/// immutable and shared by every replay of the prepared operation.
struct WriteTable {
    table: Table,
    source: Table,
    policies: Rc<Schema>,
    version: crate::ids::SchemaVersionId,
    stored_names: bool,
}

impl WriteTable {
    /// Whether a new row may leave out `column` of the layout, which then
    /// holds null. The store may hold nulls in a column the writer's version
    /// requires (SPEC 10.11); only a received or persisted commit, whose
    /// writer's version may declare it optional, writes one.
    fn may_omit(&self, column: &crate::values::Column) -> bool {
        column.nullable()
            && (self.stored_names
                || self
                    .source
                    .by_stored_column(&column.stored)
                    .is_none_or(crate::values::Column::nullable))
    }
}

struct WriteLayouts {
    schema: Rc<Schema>,
    version: crate::ids::SchemaVersionId,
    tables: HashMap<String, Rc<WriteTable>>,
}

#[derive(Clone)]
struct PreparedWrite {
    layout: Rc<WriteTable>,
    op: StagedOp,
}

/// A staged mergeable transaction handle (`Db::mergeable_tx`). Writes are
/// staged in order and applied as one commit; each staged write sees the
/// earlier ones, as Jazz's transaction overlay does. Dropping the handle
/// discards its staged writes. Other Db operations never join this transaction.
pub struct MergeableTxHandle<
    'a,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    tx: TxRef<'a, Driver>,
    identity: WriteIdentity,
}

#[derive(Clone, Debug)]
pub(crate) enum StagedOp {
    Insert(String, BTreeMap<String, Value>, InsertOptions),
    Update(String, RowUuid, BTreeMap<String, Value>, UpdateOptions),
    /// The fourth field is what the upsert gives the columns it leaves
    /// out if it creates the row, by stored names: a replicated upsert's
    /// writer's defaults (see `Store::upload_op`); empty on a local one.
    Upsert(
        String,
        RowUuid,
        BTreeMap<String, Value>,
        BTreeMap<String, Value>,
        UpsertOptions,
    ),
    Delete(String, RowUuid, DeleteOptions),
    Restore(
        String,
        RowUuid,
        Option<BTreeMap<String, Value>>,
        RestoreOptions,
    ),
    Move(String, BranchSelector, BranchSelector, RowUuid),
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    pub async fn mergeable_tx(&self) -> Result<MergeableTxHandle<'_, Driver>, Error> {
        let id = OpenTransactionId::new();
        self.begin_mergeable(id).await?;
        Ok(MergeableTxHandle {
            tx: self.tx_ref(id),
            identity: WriteIdentity::Database,
        })
    }

    /// A staged transaction whose writes are authored by `author`.
    pub async fn mergeable_tx_for_identity(
        &self,
        author: AuthorSubject,
    ) -> Result<MergeableTxHandle<'_, Driver>, Error> {
        let id = OpenTransactionId::new();
        self.begin_mergeable(id).await?;
        Ok(MergeableTxHandle {
            tx: self.tx_ref(id),
            identity: WriteIdentity::Attribution(author),
        })
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// A branch move: a source tombstone plus a destination insert (or a
    /// restore of an earlier destination tombstone), in one commit.
    #[allow(clippy::too_many_arguments)]
    async fn move_row(
        &self,
        prune: bool,
        stamp: &Stamp,
        write: &WriteTable,
        from: BranchSelector,
        to: BranchSelector,
        row: RowUuid,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        let t = &write.table;
        let key = t.selector_key(&from)?;
        let mut cells = BTreeMap::new();
        for column in &t.columns {
            if t.branch_by.contains(&column.name) {
                continue;
            }
            let sql = format!(
                "SELECT {} FROM {} WHERE id = ?1 AND _branch = ?2 AND (_state & {STATE_DELETED}) = 0",
                quote(&column.stored),
                quote(&t.stored)
            );
            let cell: Sql = self
                .conn
                .cached_row(
                    &sql,
                    crate::storage::params![row.0.as_bytes().to_vec(), key],
                    |r| r.get(0),
                )
                .await
                .map_err(|_| rejected(format!("move source {row:?} does not exist")))?;
            let value = column_from_sql(column, cell.as_ref(), &self.chunks).await?;
            if let Some(value) = value {
                cells.insert(column.name.clone(), value);
            }
        }
        self.delete(
            prune,
            stamp,
            write,
            row,
            &Target::Exact(from),
            Who::Local,
            seq,
        )
        .await?;
        // The moved row carries its stored cells: they are not re-checked.
        let to = Target::Exact(to);
        match self.locate(t, row, &to).await? {
            Located::Row { deleted: true, .. } => {
                self.restore(
                    prune,
                    stamp,
                    write,
                    row,
                    Some(cells),
                    Cells::Carried,
                    &to,
                    Who::Local,
                    seq,
                )
                .await
            }
            _ => {
                self.insert(
                    stamp,
                    write,
                    cells,
                    Cells::Carried,
                    Some(row),
                    &to,
                    Who::Local,
                    seq,
                )
                .await
            }
        }
    }
}

impl<Driver: SqlConnection + Send> MergeableTxHandle<'_, Driver> {
    pub async fn insert(
        &self,
        table: &str,
        cells: BTreeMap<String, Value>,
        opts: InsertOptions,
    ) -> Result<WriteHandle, Error> {
        self.tx
            .insert(
                table,
                cells,
                InsertOptions {
                    identity: in_transaction(opts.identity, self.identity.clone())?,
                    ..opts
                },
            )
            .await
    }
    pub async fn update(
        &self,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        opts: UpdateOptions,
    ) -> Result<(), Error> {
        self.tx
            .update(
                table,
                row,
                cells,
                UpdateOptions {
                    identity: in_transaction(opts.identity, self.identity.clone())?,
                    ..opts
                },
            )
            .await
            .map(drop)
    }
    pub async fn upsert(
        &self,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        opts: UpsertOptions,
    ) -> Result<(), Error> {
        self.tx
            .upsert(
                table,
                row,
                cells,
                UpsertOptions {
                    identity: in_transaction(opts.identity, self.identity.clone())?,
                    ..opts
                },
            )
            .await
            .map(drop)
    }
    pub async fn delete(
        &self,
        table: &str,
        row: RowUuid,
        opts: DeleteOptions,
    ) -> Result<(), Error> {
        self.tx
            .delete(
                table,
                row,
                DeleteOptions {
                    identity: in_transaction(opts.identity, self.identity.clone())?,
                    ..opts
                },
            )
            .await
            .map(drop)
    }
    pub async fn restore(
        &self,
        table: &str,
        row: RowUuid,
        content: Option<BTreeMap<String, Value>>,
        opts: RestoreOptions,
    ) -> Result<(), Error> {
        self.tx
            .restore(
                table,
                row,
                content,
                RestoreOptions {
                    identity: in_transaction(opts.identity, self.identity.clone())?,
                    ..opts
                },
            )
            .await
            .map(drop)
    }
    pub async fn move_between_branches(
        &self,
        table: &str,
        source: BranchSelector,
        destination: BranchSelector,
        row: RowUuid,
    ) -> Result<(), Error> {
        self.tx
            .stage(StagedOp::Move(table.to_owned(), source, destination, row))
            .await
    }
    pub async fn all_prepared(&self, prepared: &PreparedQuery) -> Result<Vec<CurrentRow>, Error> {
        self.tx.all_prepared(prepared).await
    }
    pub async fn commit(self) -> Result<TxReceipt, Error> {
        self.tx.db.commit_mergeable_handle(self.tx.id).await
    }
}
impl<Driver: SqlConnection + Send> Drop for MergeableTxHandle<'_, Driver> {
    fn drop(&mut self) {
        // Commit normally takes the batch. Also clean up if admission was
        // closed before it could do so, or if the handle was abandoned.
        let _ = self.tx.db.abandon_transaction_handle(self.tx.id);
    }
}

// ---- schema views ---------------------------------------------------------

/// Content-addressed identity of an exact typed schema view (structure,
/// defaults and policies), as in Jazz.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchemaViewId([u8; 32]);

impl SchemaViewId {
    fn for_schema(schema: &JazzSchema) -> Self {
        let bytes =
            serde_json::to_vec(schema.public_schema()).expect("public schema always serializes");
        Self(jazz_types::sha256::derive_key(
            "jazz typed schema view id v1",
            &bytes,
        ))
    }
}

fn schema_error(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::Schema, message)
}

/// The changes a schema view may make over the owner's schema without an
/// explicit lens: add and drop columns, add tables. Everything else names
/// what it changed (Jazz's `direct_schema_view_lens` rules).
fn check_direct_lens(source: &JazzSchema, target: &JazzSchema) -> Result<(), Error> {
    for source_table in source.tables() {
        let Some(target_table) = target.tables().iter().find(|t| t.name == source_table.name)
        else {
            continue;
        };
        let name = &target_table.name;
        if source_table.references != target_table.references {
            return Err(schema_error(format!(
                "schema view changes references on {name} without an explicit lens"
            )));
        }
        if source_table.merge_strategies != target_table.merge_strategies
            || source_table.merge_fns != target_table.merge_fns
        {
            return Err(schema_error(format!(
                "schema view changes merge strategies on {name} without an explicit lens"
            )));
        }
        if source_table.indexed_columns != target_table.indexed_columns
            || source_table.composite_indexes != target_table.composite_indexes
        {
            return Err(schema_error(format!(
                "schema view changes indices on {name} without explicit index admission"
            )));
        }
        for column in &target_table.columns {
            if let Some(source) = source_table.columns.iter().find(|c| c.name == column.name)
                && source.column_type != column.column_type
            {
                return Err(schema_error(format!(
                    "schema view changes type of {name}.{} without an explicit lens",
                    column.name
                )));
            }
        }
    }
    Ok(())
}

/// Whether every index `schema` declares is among `admitted`'s, table by
/// table: a store serving `admitted` already holds what `schema` plans on.
fn indexes_cover(admitted: &JazzSchema, schema: &JazzSchema) -> bool {
    schema.tables().iter().all(|table| {
        admitted
            .tables()
            .iter()
            .find(|known| known.name == table.name)
            .is_some_and(|known| {
                table.indexed_columns.is_subset(&known.indexed_columns)
                    && table.composite_indexes.is_subset(&known.composite_indexes)
            })
    })
}

/// Whether two schemas store rows identically and govern them alike: equal
/// in every table but their indexes (`indexed_columns`,
/// `composite_indexes`).
fn same_storage(left: &JazzSchema, right: &JazzSchema) -> bool {
    same_tables(left, right, |l, r| {
        let mut l = l.clone();
        let mut r = r.clone();
        for table in [&mut l, &mut r] {
            table.indexed_columns.clear();
            table.composite_indexes.clear();
        }
        l == r
    })
}

fn same_tables(
    left: &JazzSchema,
    right: &JazzSchema,
    same: impl Fn(&crate::schema::TableSchema, &crate::schema::TableSchema) -> bool,
) -> bool {
    left.tables().len() == right.tables().len()
        && left.tables().iter().all(|l| {
            right
                .tables()
                .iter()
                .any(|r| l.name == r.name && same(l, r))
        })
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    /// A handle that reads and writes as a sync session declaring schema
    /// `version` is served: by that admitted version's names, governed by
    /// the current schema's policies. `None` while `version` is not
    /// admitted.
    pub fn governed_view(&self, version: crate::ids::SchemaVersionId) -> Option<Db<Driver>> {
        let view = self
            .inner
            .published_versions
            .borrow_mut()
            .as_mut()?
            .get(version)?;
        Some(Db {
            inner: self.inner.clone(),
            view: Some(view),
            defer_fetches: self.defer_fetches,
            origin: None,
        })
    }

    /// Grows each time the chunk store answered fetches (or reads of nodes
    /// it failed to fetch may ask again): a read that failed waiting on
    /// offloaded nodes ([`Self::deferring_chunk_fetches`]) is worth trying
    /// again only once this changed.
    pub fn chunk_fetches_answered(&self) -> u64 {
        self.inner.chunks.answered()
    }

    /// This handle, but a read or write that waits on offloaded nodes of a
    /// host-run chunk store ([`crate::options::DbConfig::with_host_chunk_io`])
    /// fails at once with the missing-chunks error instead of fetching them
    /// on this thread; they stay wanted, so the host's next fetches read
    /// them and the caller tries again once they land. A server serving
    /// many sessions on one thread uses it, so one session's slow chunk
    /// store read never stalls the others.
    pub fn deferring_chunk_fetches(mut self) -> Db<Driver> {
        self.defer_fetches = true;
        self
    }

    /// [`Self::governed_view`] for a session pinned to published bundle
    /// `bundle` (see [`Self::check_session_pin`]): governed by the
    /// bundle's policies instead of the current schema's. Without a bundle
    /// it is [`Self::governed_view`]. `None` while `version` is not
    /// admitted or the bundle does not resolve.
    pub async fn pinned_view(
        &self,
        version: crate::ids::SchemaVersionId,
        bundle: Option<&crate::catalogue::BundleId>,
    ) -> Result<Option<Db<Driver>>, Error> {
        let _operation = self.write_operation().await;
        let Some(bundle) = bundle else {
            return Ok(self.governed_view(version));
        };
        let inner = self.inner.without_overlay();
        let Some((_, governing)) = inner.bundle(bundle).await? else {
            return Ok(None);
        };
        let Some(view) = inner.governed_by(version, governing) else {
            return Ok(None);
        };
        Ok(Some(Db {
            inner: self.inner.clone(),
            view: Some(view),
            defer_fetches: self.defer_fetches,
            origin: None,
        }))
    }

    /// Lower the app's migrations if they were left for later.
    fn lower_migrations(&self) -> Result<(), Error> {
        let later = self.inner.later.borrow().clone();
        if let Some(lower) = later {
            let migrations = lower().map_err(schema_error)?;
            self.inner.later.take();
            self.add_migrations(migrations);
        }
        Ok(())
    }

    /// Ship more of the app's versions and lenses (see
    /// [`DbConfig::with_migrations`]): a client learns an app's migrations
    /// when it first sees the app, not only when it opens.
    pub(crate) fn add_migrations(&self, migrations: Migrations) {
        let mut known = self.inner.migrations.borrow_mut();
        for schema in migrations.schemas {
            let version = schema.version_id();
            if !known.schemas.iter().any(|s| s.version_id() == version) {
                known.schemas.push(schema);
            }
        }
        for lens in migrations.lenses {
            if !known
                .lenses
                .iter()
                .any(|l| l.source == lens.source && l.target == lens.target)
            {
                known.lenses.push(lens);
            }
        }
    }

    /// Register a typed schema view. The handle shares this owner's store,
    /// batches, clock and subscriptions; it reads and writes its own columns
    /// of the physical tables, which hold the union of every admitted view.
    pub async fn register_schema_view(&self, schema: JazzSchema) -> Result<Db<Driver>, Error> {
        let _operation = self.write_operation().await;
        self.register_view_under_lease(schema).await
    }

    async fn register_view_under_lease(&self, schema: JazzSchema) -> Result<Db<Driver>, Error> {
        // A version the app's lenses lead to is admitted as the authority
        // admits it, not named against the current one.
        self.admit_along_migrations(&schema).await?;
        let logical = {
            let inner = self.inner.without_overlay();
            let version = schema.version_id();
            if let Some((_, admitted)) = Rc::make_mut(&mut *inner.admitted.borrow_mut())
                .iter_mut()
                .find(|(id, _)| *id == version)
            {
                let same_policies =
                    |l: &crate::schema::TableSchema, r: &crate::schema::TableSchema| {
                        l.read_policy == r.read_policy && l.write_policies == r.write_policies
                    };
                // A version mirrored from the upstream's catalogue travels
                // without its policies: the view brings them.
                if !same_tables(admitted, &schema, same_policies)
                    && same_tables(admitted, &schema.without_permissions(), same_policies)
                {
                    // Keeping the indexes the store serves for the version.
                    *admitted = schema.with_single_column_indexes_of(admitted);
                }
                if !same_tables(admitted, &schema, same_policies) {
                    return Err(schema_error(
                        "schema view policy metadata conflicts with its admitted structural schema",
                    ));
                }
                // A view may declare fewer indexes than the store serves for
                // its version (another build sharing it added some, see
                // `admit_sibling_build`), never one the store lacks.
                if !indexes_cover(admitted, &schema) {
                    return Err(schema_error(
                        "schema view index metadata conflicts with its admitted structural schema",
                    ));
                }
            } else {
                // A version this file admitted before (it has stored names)
                // was checked then; it may since be more than one lens away.
                if inner.names().get(&version).is_none() {
                    check_direct_lens(&inner.owner().jazz, &schema)?;
                }
            }
            let base = inner.owner().names();
            let logical = inner.names().resolve(&schema, &[], Some(&base))?;
            inner.names().check_branches(&logical)?;
            inner.names().check_types(&logical)?;
            inner
                .write_admission(&logical, Vec::new(), Vec::new(), false)
                .await?;
            if !inner.admitted().iter().any(|(id, _)| *id == version) {
                Rc::make_mut(&mut *inner.admitted.borrow_mut()).push((version, schema.clone()));
            }
            inner
                .views
                .borrow_mut()
                .entry(SchemaViewId::for_schema(&schema))
                .or_insert(schema);
            self.inner.publish_schema();
            logical
        };
        Ok(Db {
            inner: self.inner.clone(),
            view: Some(Rc::new(logical)),
            defer_fetches: self.defer_fetches,
            origin: None,
        })
    }

    pub async fn schema_view(&self, id: SchemaViewId) -> Result<Db<Driver>, Error> {
        let _operation = self.write_operation().await;
        let schema = self
            .inner
            .views
            .borrow()
            .get(&id)
            .cloned()
            .ok_or_else(|| schema_error(format!("schema view {id:?} is not registered")))?;
        self.register_view_under_lease(schema).await
    }

    pub fn schema_view_id(&self) -> SchemaViewId {
        SchemaViewId::for_schema(
            &self
                .view
                .as_ref()
                .unwrap_or(&self.inner.published_schema.borrow())
                .jazz,
        )
    }
}

// ---- open transaction batches ---------------------------------------------

/// An open, owner-wide transaction batch. Writes are staged (with the schema
/// view that staged them) and applied at commit; reads overlay them.
/// A batch's staged writes applied in the open `overlay` savepoint.
struct Overlay {
    batch: OpenTransactionId,
    /// How many of the batch's writes it holds.
    applied: usize,
    /// `changed` before the overlay, restored when it is undone.
    mark: usize,
}

/// Rows a unit's checks may take as evidence, by stored table.
pub(crate) type GroundedRows = BTreeMap<String, BTreeSet<[u8; 16]>>;

/// The store behind its one gate: every borrow first undoes a transaction
/// handle's overlay, so nothing but that handle's next stage or read sees
/// it.
struct Store<
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    wakes: Rc<sync::Wakes>,
    sessions: RefCell<Vec<sync::Session>>,
    /// Set once connected upstream: this store is a replica.
    client: RefCell<Option<sync::Client>>,
    /// Live subscription groups and their invalidation index.
    fan: RefCell<fanout::Fanout>,
    /// Per stored table, how many composite support column sets the
    /// server's sessions hold (see `sync::CompositeTables`): a written row
    /// of a table no session follows that way skips the sessions' sets.
    composite_tables: sync::CompositeTables,
    /// Where each admitted version stores its tables and columns.
    names: RefCell<Rc<crate::names::Names>>,

    /// Admitted structural schemas with their version ids (hashing a
    /// whole schema is too slow to repeat per session per tick).
    admitted: RefCell<Rc<Vec<(crate::ids::SchemaVersionId, JazzSchema)>>>,

    /// `owner.jazz.version_id()`, which hashes the whole schema.
    owner_version: Cell<crate::ids::SchemaVersionId>,
    /// The owner's current schema.
    owner: RefCell<Rc<Schema>>,
    /// The stored tables: the union of every admitted schema, keyed and
    /// named by stored names.
    physical: RefCell<Rc<Schema>>,
    /// While a store that had no tables is opened along the app's
    /// migrations: the DDL of `physical`, none of which has run yet
    /// ([`Store::create_deferred_tables`] runs it). The tables hold no rows
    /// until then, so admitting a version writes none either.
    deferred_ddl: RefCell<Option<crate::values::DeferredDdl>>,
    /// [`Store::admitted_types`] of the admitted versions listed, a prefix
    /// of `admitted`.
    admitted_types: RefCell<AdmittedTypes>,
    clock: Box<dyn Fn() -> u64>,
    /// When this store was opened, by `clock`.
    opened_ms: u64,
    resumes_after: Cell<Option<u64>>,
    /// Its clock and holds as a shard ([`shard`]); inert unsharded.
    shard: RefCell<shard::ShardState>,
    claims: RefCell<HashMap<AuthorSubject, BTreeMap<String, Value>>>,
    /// Nodes a large-value edit consolidated, stored when the edited cell
    /// is bound inside the write's transaction.
    pending_nodes: RefCell<Vec<Rc<jazz_types::large_values::PreparedLargeValue>>>,
    /// Descriptors this store's own edit derived for the write in flight:
    /// trusted as built, so binding them re-validates nothing.
    derived: RefCell<Vec<jazz_types::large_values::LargeValueRef>>,
    /// Rows written since the last server tick (only while serving).
    since_tick: RefCell<Vec<(String, RowUuid, Vec<u8>)>>,
    /// On the authority, what each row of the upload being applied was
    /// built on (SPEC 4 §4.6), by (stored table, row, branch key): a text
    /// merge reads its base from it. Empty otherwise.
    merge_bases: RefCell<HashMap<(String, RowUuid, Vec<u8>), sync::Built>>,
    /// On the authority, for each head row of the upload being applied that
    /// a branch-view write copies from its base, the base row's branch key
    /// and the version of it the write was built on: a text merge over the
    /// head reads its base there (SPEC 11 §11.4). Empty otherwise.
    ///
    /// Deliberately never persisted (`_base` keeps head-key bases only): the
    /// merge is computed within this one admission, and a merged version
    /// keeps its as-sent copy (INV-HIST-24), so later chains resolve from
    /// the head's own history. A cross-key base in `_base` would make the
    /// head's history depend on the base's.
    inherited_merge_bases: RefCell<InheritedMergeBases>,
    /// How many history versions merge decisions have read (SPEC 4 §4.3):
    /// what their cost is measured by.
    #[cfg(any(test, feature = "testing"))]
    decision_reads: Cell<u64>,
    /// How many decisions the bounded read took the fast path on where the
    /// whole-row read merged (a chain ending at a blind link, SPEC 4 §4.3).
    #[cfg(feature = "testing")]
    blind_link_fast_paths: Cell<u64>,
    /// On the authority, the text merge decisions of the upload being
    /// applied, by cell ([`text_marks`]). Empty otherwise.
    decisions: RefCell<text_marks::Decisions>,
    /// Every merge decision that said "merge", for tests to compare
    /// plaintext and encrypted Core by.
    #[cfg(feature = "testing")]
    decision_log: RefCell<Vec<text_marks::DecisionRecord>>,
    /// The decisions of the upload being applied, logged once it lands.
    #[cfg(feature = "testing")]
    decision_log_pending: RefCell<Vec<text_marks::DecisionRecord>>,
    /// Cell origins by cell and image: found here ([`Store::cell_origin`])
    /// or, on a replica, received with the image (SPEC 8 §8.4.1). Bounded.
    origins: RefCell<text_marks::OriginCache>,
    /// The merge inputs and annotated rows reads asked the upstream for,
    /// and when: each is asked for again only once its answer is overdue.
    merge_fetches: RefCell<HashMap<sync::MergeFetchKey, web_time::Instant>>,
    /// How many times merge answers (inputs, merge rows, annotations)
    /// arrived from the upstream: what a waiting read watches for.
    merge_answers: Cell<u64>,
    /// Removals from each stored table's current rows that wrote no newer
    /// version (see [`sync::Removals`]), and the count of all of them so
    /// far: a relay judges an upstream answer by them.
    removals: RefCell<HashMap<String, sync::Removals>>,
    removal_seq: Cell<u64>,
    /// The upstream read whose answer's listing the removals now made
    /// carry out, if any (see [`sync::Removals`]).
    removal_source: Cell<Option<u64>>,
    /// Testing: no settled image matches a local unsettled version's cell
    /// ([`Db::unnameable_merge_images_for_test`]).
    #[cfg(feature = "testing")]
    unnameable_merge_images: Cell<bool>,
    /// Tests: every branch view of this store's sessions reads as waiting
    /// for large-value chunks ([`Db::views_awaiting_chunks_for_test`]).
    #[cfg(any(test, feature = "testing"))]
    views_awaiting_for_test: Cell<bool>,
    /// The authority's own commit is recording copy rows: origins found
    /// meanwhile are not cached.
    origins_uncached: Cell<bool>,
    /// The rows the upload being applied copied into branch heads
    /// ([`Store::note_copy`]).
    copies: RefCell<Vec<text_marks::PendingCopy>>,
    /// The encrypted text cells the upload being applied writes.
    authored_in_upload: RefCell<BTreeSet<text_marks::CellKey>>,
    /// Whether this store is admitting an upload as the authority, which
    /// alone records marks and copies (E2EE §5.7).
    deciding: Cell<bool>,
    /// Whether the upload being applied is a serializable unit: its writes
    /// never reach the text merge (SPEC 3 §3.7, `INV-TX-20`), so no merge
    /// decision, plaintext merge or mark is made for it.
    serializable_unit: Cell<bool>,
    /// How many mark lookups cell origins have made.
    #[cfg(any(test, feature = "testing"))]
    origin_lookups: Cell<u64>,
    /// Whether Core is inserting its own mark or copy row, which no other
    /// writer may (E2EE R20, [`text_resolutions`]).
    core_merge_write: Cell<bool>,
    /// The unit being applied, as R20 sees it: how many writes it made
    /// (Core's own merge rows aside) and whether one was a resolution,
    /// which must be the unit's only write ([`text_resolutions`]).
    unit_shape: Cell<(u32, bool)>,
    /// What the session whose commit is being applied holds (SPEC 19.4):
    /// set while a synced commit applies, `None` for local writes.
    possession: RefCell<Option<Rc<crate::large::Possession>>>,
    /// The order of each of this store's own commits it knows unsettled
    /// (on a relay, of each session commit it carries too), by local seq:
    /// its HLC is where the commit's versions are ([`Pos::pending`]), its
    /// writer (node, tx) what history keeps them under (`_writer`).
    own_order: RefCell<HashMap<u64, sync::Order>>,
    /// Published bundles sessions are pinned to, resolved: the write
    /// version each selects and the schema its policies govern by.
    bundles:
        RefCell<HashMap<crate::catalogue::BundleId, (crate::ids::SchemaVersionId, Rc<Schema>)>>,
    views: RefCell<BTreeMap<SchemaViewId, JazzSchema>>,
    /// Read contexts found to name a published bundle (with the claims
    /// they digest), so a resume under another bundle looks each up once
    /// (see `Store::settled_view`). A published bundle stays published.
    settled_bundles: RefCell<HashMap<[u8; 32], crate::catalogue::BundleId>>,
    /// A transaction handle's staged writes left applied between its
    /// stages (see [`Db::in_overlay`]); undone by [`Store`] before any
    /// other use of the store.
    overlay: RefCell<Option<Overlay>>,
    /// The newest commit seq handed out: the authority's seq, or on a
    /// replica its own commit counter (its commits' tx).
    seq: Cell<u64>,
    /// Applying writes made over an older image (an authority ingesting
    /// an upload, a replica replaying its pending writes): an edit or a
    /// delete of a row deleted since applies and leaves it deleted (SPEC 4,
    /// INV-HIST-8). A fresh local write over a tombstone it can see is
    /// refused instead.
    merging: Cell<bool>,
    /// The kind of this store's own versions: [`sync::PENDING`] on a
    /// replica, [`sync::ACCEPTED`] (0) until it becomes one.
    me: Cell<i64>,
    /// The commit seq and time of the last local stamp: writes of one commit
    /// share a time, and later commits get strictly later ones, so
    /// `$createdAt` orders this node's writes even within one millisecond.
    last_stamp: Cell<(u64, i64)>,
    /// Where this open's range of `counter_totals.v1` starts (see
    /// `counting.rs`), once it has one.
    totals_from: Cell<Option<u64>>,
    /// The newest commit HLC this store gave or saw (see
    /// [`Store::next_hlc`]). Apart from `last_stamp`: a clock seen from
    /// another writer moves no `$createdAt`/`$updatedAt` this store stamps.
    hlc_last: Cell<u64>,
    /// The values as sent of the upload's text writes, by row version and
    /// stored column: for a write its merge changed, the value and its
    /// bound cell (kept by [`Store::record_as_sent`]); `None` for one left
    /// as sent.
    as_sent: RefCell<AsSent>,
    /// The current schema named by stored names, which replicated writes
    /// apply under ([`Schema::stored_view`]), keyed by the owner it was
    /// built from, with the physical schema and latest-only tables it was
    /// built from.
    #[allow(clippy::type_complexity)]
    stored_view: RefCell<Option<(*const Schema, Rc<Schema>, Rc<BTreeSet<String>>, Rc<Schema>)>>,
    /// [`Store::retention`], keyed by the names and admitted versions it was
    /// built from and the owner's version.
    #[allow(clippy::type_complexity)]
    retention: RefCell<
        Option<(
            (
                Rc<crate::names::Names>,
                Rc<Vec<(crate::ids::SchemaVersionId, JazzSchema)>>,
                crate::ids::SchemaVersionId,
            ),
            Rc<BTreeSet<String>>,
        )>,
    >,
    /// [`Store::retention_of`], by version.
    retention_by_version: RefCell<HashMap<crate::ids::SchemaVersionId, Rc<BTreeSet<String>>>>,
    /// Views governed by a bundle's policies (see `Store::governed_view`),
    /// by bundle, with the view each was built from.
    bundle_views: RefCell<HashMap<crate::catalogue::BundleId, (Rc<Schema>, Rc<Schema>)>>,
    /// Views [`Store::governed_by`] built, by version and governing
    /// bundle, with what each was built from: one is reused only while
    /// every input is the same `Rc`, and cleared when it reaches
    /// [`GOVERNED_VIEWS_MAX`].
    governed_views: RefCell<
        HashMap<
            (
                crate::ids::SchemaVersionId,
                Option<crate::catalogue::BundleId>,
            ),
            (GovernedFrom, Rc<Schema>),
        >,
    >,
    /// The stored views sessions' commits apply under (see
    /// `Store::session_stored_view`), by bundle and written version, with
    /// the stored view each was built from.
    #[allow(clippy::type_complexity)]
    version_stored_views: RefCell<
        HashMap<
            (
                Option<crate::catalogue::BundleId>,
                crate::ids::SchemaVersionId,
            ),
            (Rc<Schema>, Rc<Schema>),
        >,
    >,
    /// When pulls the chunk store failed to answer at once are asked of it
    /// again.
    store_retry: RefCell<sync::StoreRetry>,
    /// Interned author codes (see [`Store::author_code`]), cached both ways.
    authors: RefCell<AuthorCodes>,
    /// By stored table and whether into its history: the columns the last
    /// image stored there had, and the insert that stores them. A sync
    /// batch stores thousands of images of a few tables.
    image_inserts: RefCell<HashMap<(String, bool), (Vec<String>, String)>>,
    /// While a replica stores a message's images: their rows' current
    /// images, read at once (see `Store::begin_current_batch`).
    current_batch: RefCell<Option<HashMap<(String, RowUuid, Vec<u8>), Option<sync::Image>>>>,
    /// Policy-check statements kept per (schema, table, operation, author):
    /// see [`Store::check_in`]. Per store, not per thread: one thread can
    /// host several stores, and a schema one of them frees can be
    /// reallocated at the same address for another.
    check_plans: RefCell<CheckPlans>,
    /// Rows written since the last dispatch: (table, id, branch key).
    changed: RefCell<Vec<(String, RowUuid, Vec<u8>)>>,
    /// The write checks of the unit being applied, run at its end.
    deferred: RefCell<Option<Vec<DeferredCheck>>>,
    /// Rows a unit's trusted writes (no write check) left behind, by stored
    /// table: they need no evidence, so its grounding starts from them.
    trusted_rows: RefCell<BTreeMap<String, BTreeSet<[u8; 16]>>>,
    /// The inherited rows the unit being applied (or the staging overlay)
    /// copied into a branch head: (stored table, row, head key) to the base
    /// key it acted on. The unit's later writes to the head row act on that
    /// base row (SPEC 7). Cleared at every unit and overlay boundary
    /// ([`Store::start_unit_heads`]), never left to another unit.
    inherited_heads: RefCell<InheritedHeads>,
    /// Rows of latest-only tables the current unit deleted: (stored table,
    /// row, branch key). Their history is pruned once the unit has passed
    /// its checks ([`Store::prune_unit_deletes`]), which read the versions
    /// the deletes superseded; cleared when a unit or a standalone write
    /// starts, and when a unit rolls back.
    unit_deletes: RefCell<Vec<(String, RowUuid, Vec<u8>)>>,
    /// Each stored table's column positions, the codes authored-column
    /// bitmasks use (SPEC 4 §4.6), read on first use.
    column_codes: RefCell<HashMap<String, HashMap<String, u32>>>,
    /// Images a replica dropped since the last dispatch (evictions and
    /// rebases), for keyed invalidation.
    gone: RefCell<Vec<sync::Image>>,
    /// One-way, owner-wide fence for new application mutations during close.
    mutation_admission_closed: Cell<bool>,
    /// Shared so a scope can run while the store is borrowed afresh
    /// inside it ([`crate::storage::Storage::scope`]).
    conn: Rc<crate::storage::Storage<Driver>>,
    /// Enum variants a write may hold though its schema does not declare
    /// them, by table and column: only an import of rows another store
    /// kept sets any ([`Db::keep_variants_for_import`]).
    kept_variants: RefCell<BTreeMap<(String, String), BTreeSet<String>>>,
    /// Times a write check copied the evidence set it shares with its
    /// batch: what tests of staging cost count.
    #[cfg(any(test, feature = "testing"))]
    evidence_copies: std::cell::Cell<usize>,
    /// Times a staged write copied the fresh-insert set it shares with its
    /// batch ([`Batch::inserted`]): what tests of staging cost count.
    #[cfg(any(test, feature = "testing"))]
    inserted_copies: std::cell::Cell<usize>,
    /// Large-value chunks: the cache the collation and decoders read.
    chunks: Arc<crate::large::Chunks>,
    /// The node SYSTEM provenance names ([`crate::options::DbConfig::system_node`]).
    system_node: crate::ids::NodeUuid,
    identity: DbIdentity,
    /// The diff steps a text merge may take ([`jazz_text::MERGE_WORK_BUDGET`]
    /// unless a test lowers it).
    merge_budget: Cell<u64>,
    /// The tokens of the values text merges cut lately: a merge of a value
    /// a few edits from one of them reuses its cut. Only speeds merges up;
    /// never changes one ([`jazz_text::merge_with`]).
    merge_tokens: RefCell<jazz_text::TokenCache>,
    /// A wall clock tests set (see `Db::set_clock_for_test`).
    clock_for_test: Cell<Option<i64>>,
    seed_floor: Cell<u64>,
    ids: RefCell<Box<dyn RowIdSource>>,
    /// Uploads the authority refused, by commit seq, kept for a host that
    /// reports them (see [`Db::track_upstream_rejections`]).
    upstream_rejections: RefCell<Option<Vec<UpstreamRejection>>>,
    /// A replica whose store does not outlive it (a foreground over a
    /// durable relay): its local reads wait for the upstream's view too.
    non_durable: Cell<bool>,
    /// This store lives in a file, which may reopen as an older state than
    /// it last uploaded from: a lost tail (an IndexedDB commit still queued
    /// at a crash, power loss under `synchronous=NORMAL`) or a restored
    /// backup. As a replica it numbers its own commits after its wall
    /// clock too, so a reopened file never hands out a transaction id it
    /// may already have uploaded (see [`Store::next_seq`]).
    reopenable: bool,
    /// Every session but SYSTEM's must be pinned to a published bundle
    /// (see [`Db::require_session_pins`]).
    pins_required: Cell<bool>,
    /// The stored tables with a `_jazz_withheld` marker (see
    /// `sync::WITHHELD_DDL`), or that had one since the store opened: only
    /// their reads skip markers.
    withheld: RefCell<Rc<BTreeSet<String>>>,
    /// Whether `_jazz_withheld` has its markers' position column `at`, or
    /// will have it when created (see `sync::WITHHELD_DDL`). A table from
    /// before it gains it with its first positioned marker, never on open.
    withheld_positioned: Cell<bool>,
    /// Query statements that ran slow, until the host takes them
    /// ([`Db::take_slow_queries`]).
    slow: RefCell<crate::slow::SlowLog>,
    /// Catalogue versions an upstream sent that this build cannot read,
    /// with why (see [`crate::sync::CatalogueSchema`]): skipped, not taken.
    unsupported_versions: RefCell<BTreeMap<crate::ids::SchemaVersionId, String>>,
    /// Text merges that ran past their work budget since the host last
    /// took them ([`Db::take_merge_fallbacks`]).
    merge_fallbacks: RefCell<MergeFallbacks>,
    /// The global authority: what it settles is durable at `Global`.
    authority: Cell<bool>,
    /// Durability acks to sessions held until the host has persisted the
    /// store, for a host whose file writes complete after the commit
    /// returns (see [`Db::defer_durability_acks`]).
    held_acks: RefCell<Option<sync::HeldAcks>>,
    /// Whether `_jazz_pruned_txs` exists, as last read (see
    /// `sync::has_pruned_txs`).
    pruned_txs: std::cell::Cell<Option<sync::Known>>,
    /// Sessions the server ended, with why, until the host takes them
    /// ([`Db::take_closed_subscribers`]). Kept only for a host that does
    /// ([`Db::track_closed_subscribers`]), so that one which never takes
    /// them does not accumulate them.
    closed: RefCell<Option<Vec<(sync::SubscriberId, Error)>>>,
    /// While a server tick fans out to its sessions: the rows each
    /// followed key found, read once for every session following it
    /// (see `sync::FollowMemo`).
    follow_memo: Rc<RefCell<Option<sync::FollowMemo>>>,
    /// What this store's own tables say and never changes once written
    /// (see [`sync::StoreFacts`]): kept in memory instead of read per
    /// request.
    facts: RefCell<sync::StoreFacts>,
    /// Limits on local streaming uploads and on pushed nodes awaiting
    /// their commit.
    staging_policy: Cell<LargeValueStagingPolicy>,
    /// See [`sync::BASE_WAIT`].
    base_wait: Cell<std::time::Duration>,
    /// Dropped uploads queue cleanup without recursively borrowing the owner.
    upload_cleanup: Rc<RefCell<Vec<[u8; 32]>>>,
    /// `conn.total_changes()` after the last large-value reclaim pass that
    /// committed and left nothing queued: until a row changes again (a
    /// trigger's change counts), a pass would find nothing. `None` runs the
    /// next pass, as an opened store does, for work a crash left queued.
    reclaimed_at: Cell<Option<u64>>,
    /// Large-value reclaim passes run (diagnostics).
    #[cfg(any(test, feature = "testing"))]
    reclaim_passes: Cell<u64>,
    /// Views `Store::governed_by` built (diagnostics).
    #[cfg(any(test, feature = "testing"))]
    governed_builds: Cell<u64>,
    /// The staging ingress window: (start ms, encoded bytes admitted).
    ingress: Cell<(u64, u64)>,
    /// Ticks' gatherings of composite support column sets (see
    /// `Db::composite_scans_for_test`).
    #[cfg(any(test, feature = "testing"))]
    composite_scans: Cell<usize>,
    /// Base queries branch-view masks ran (see
    /// `Db::mask_queries_for_test`).
    #[cfg(any(test, feature = "testing"))]
    mask_queries: Cell<usize>,
    /// A cap on the bound-variable limit the newer-version check of
    /// resumed snapshot reads sizes to (see `Db::cap_parameters_for_test`).
    #[cfg(any(test, feature = "testing"))]
    parameter_cap: Cell<Option<usize>>,
    /// Bound-variable counts of the newer-version check's statements (see
    /// `Db::newer_version_checks_for_test`).
    #[cfg(any(test, feature = "testing"))]
    newer_version_checks: RefCell<Vec<usize>>,
    /// Head rows a branch view's opening left to judge once their base
    /// rows' chunks arrive (see `Db::opening_mask_deferrals_for_test`).
    #[cfg(any(test, feature = "testing"))]
    opening_mask_deferrals: Cell<usize>,
    /// The tables commit seq recovery scanned since the store opened (see
    /// `Db::seq_scans_for_test`).
    #[cfg(any(test, feature = "testing"))]
    seq_scans: RefCell<Vec<String>>,
    /// Abort the process inside the next commit seq cover, after it wrote
    /// and before its scope commits (see `Db::abort_in_seq_cover_for_test`).
    #[cfg(any(test, feature = "testing"))]
    abort_in_seq_cover: Cell<bool>,
    /// Fail the next withheld marker's write after it wrote, so the scope
    /// around it rolls back (see `Db::fail_after_next_withhold_for_test`).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fail_after_withhold: Cell<bool>,
    /// Whether some table may lack the commit seq row's triggers: the open
    /// scanned it, and the next write scope covers it
    /// ([`Store::cover_commit_seq`]).
    seq_uncovered: Cell<bool>,
    /// The creator-code indexes the store's policies call for and its file
    /// lacks, by stored table: each one's DDL ([`Store::build_next_creator_index`]).
    creator_missing: RefCell<BTreeMap<String, String>>,
    /// Whether the store has been written since it opened, so a tick may
    /// build a missing creator index ([`Store::build_next_creator_index`]).
    creator_armed: Cell<bool>,
    /// Whether `creator_missing` must be recomputed before a tick builds
    /// from it: the store opened, or admitted a version or deploy, since.
    creator_stale: Cell<bool>,
    /// Creator steps claimed in a row without completing (see
    /// [`Store::claim_creator_step`]), and when the next one is due (Unix
    /// ms; `None`: now). Each such step doubles the wait, up to
    /// [`CREATOR_RETRY_MS`], so a host that ticks while work is due does
    /// not spin, and one that ticks on demand wakes when it is due.
    creator_failures: Cell<u32>,
    creator_retry_at: Cell<Option<i64>>,
    /// Subscribers accepted so far (each one's generation).
    accepted: Cell<u64>,
    /// Staged writes replayed into a transaction overlay so far: what tests
    /// of staging cost count.
    #[cfg(any(test, feature = "testing"))]
    overlay_replays: Cell<usize>,
    /// The deadlines (store-clock ms) a ledger read waiting for its own
    /// accepted commits asked its host to be woken at (see
    /// `Db::own_settle_wakes_for_test`).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) own_settle_wakes: RefCell<Vec<u64>>,
    /// Pulls a replica sends that fail with a storage error before they
    /// read anything (see `Db::fail_next_pulls_for_test`).
    #[cfg(any(test, feature = "testing"))]
    failing_pulls: Cell<usize>,
    /// The next permission preflight sealed for sending yields once
    /// between taking it from the parked ones and sealing it (see
    /// `Db::pause_next_advice_seal_for_test`).
    #[cfg(all(feature = "e2ee-client", any(test, feature = "testing")))]
    pausing_advice_seal: Cell<bool>,
    /// Errors the next ticks fail with, for tests of a tick driver.
    #[cfg(any(test, feature = "testing"))]
    failing_ticks: RefCell<VecDeque<ErrorCode>>,
    fanout_stats: Rc<RefCell<fanout::FanoutStats>>,
    coalesced: Rc<Cell<u64>>,
    prior_served: Cell<u64>,
    /// What this store purged, by stored table ([`purge`]).
    purged: RefCell<BTreeMap<String, purge::Purged>>,
    /// How long a deleted row of a purged table is kept (ms).
    purge_horizon_ms: u64,
    /// Purge passes that failed in a row, and when the next may run (the
    /// store's clock, ms): [`Store::purge_step`] backs off after a failure.
    purge_failures: Cell<u32>,
    purge_retry_at: Cell<Option<u64>>,
    /// Purge passes that fail next, for tests of the backoff.
    #[cfg(any(test, feature = "testing"))]
    failing_purges: Cell<usize>,
    prior_hold: Cell<Option<u64>>,
    next_advice: Cell<u64>,
    upstream: RefCell<Option<Rc<sync::UpstreamPort>>>,
    prior_ack_point: Cell<u64>,
    transports: RefCell<HashMap<sync::SubscriberId, Rc<sync::SessionPort>>>,
    session_controls: RefCell<Vec<sync::SessionControl>>,
    migrations: RefCell<Migrations>,
    /// The app's migrations while nothing needed them.
    later: RefCell<Option<crate::options::LaterMigrations>>,
    backlog_limit: Rc<Cell<Option<std::num::NonZeroUsize>>>,
    pending_revision_base: Cell<u64>,
    pending: RefCell<Option<Rc<RefCell<sync::PendingQueue>>>>,
    refusals: RefCell<sync::Refusals>,
    batches: RefCell<HashMap<OpenTransactionId, Batch>>,
    /// Last sequence at entry to the active operation, before its provisional writes.
    prior_seq: Cell<u64>,
    /// Pending commits a rebase replayed (see `Db::rebase`).
    replayed_commits: Cell<u64>,
    /// Echoes a serving pass examined to match its images (see
    /// `Db::echo_probes`).
    echo_probes: Cell<u64>,
    /// See `Db::encryption_stages`.
    encryption_stage: RefCell<Option<crate::protocol::EncryptionStages>>,
    /// See `Db::encryption_stage_version`.
    encryption_stage_version: Cell<u64>,
    released_reads: RefCell<Vec<sync::ReadCleanup>>,
    /// Schema available to synchronous callers while execution is suspended.
    published_schema: RefCell<Rc<Schema>>,
    /// Resolved tables for the most recently used write schema. Staged operations
    /// retain their own layout when a different view or policy bundle is used.
    write_layouts: RefCell<Option<WriteLayouts>>,
    published_versions: RefCell<Option<PublishedVersions>>,
    /// Query shapes (with their binding) `prepare` has already validated
    /// against this schema version: it validates each once. Cleared when
    /// it reaches [`VALIDATED_SHAPES_MAX`].
    validated_shapes: RefCell<HashSet<([u8; 16], [u8; 16])>>,
    // One logical operation may release its state guard between SQL phases.
    // The lease keeps a second operation from using its transaction in between.
    operation: futures::lock::Mutex<()>,
    /// Rows the unit being applied inserted fresh (no version before the
    /// unit), by stored table: what `InsertedByThisTransaction` holds for
    /// in its write checks. Kept after the unit's checks end, so a staged
    /// write's batch can note them, until the next unit starts.
    unit_inserts: RefCell<InsertedRows>,
    /// Jazz's account registry, as the account-record checks beside the
    /// system tables' policies read it (see [`Db::set_account_registry`]).
    account_registry: RefCell<Option<Rc<dyn AccountRegistryView<Driver>>>>,
    /// The client's encryption hooks ([`crate::e2ee`]).
    #[cfg(feature = "e2ee-client")]
    e2ee: Option<Rc<dyn crate::e2ee::E2eeHooks>>,
    /// Keys this database's digests of plaintext search values, chosen at
    /// random when it opens: a digest confirms no guessed value elsewhere.
    e2ee_salt: [u8; 32],
    add_creator_as_member: bool,
}

/// Most views [`Store::governed_by`] keeps: a store has a few versions and
/// bundles, so reaching this means they churn, and it starts over.
const GOVERNED_VIEWS_MAX: usize = 64;

/// What a view [`Store::governed_by`] built was built from. The cache holds
/// these `Rc`s, so a later change to the store's names, admitted versions
/// or owner replaces them (`Rc::make_mut` copies a shared value) and the
/// view is built again.
pub(crate) struct GovernedFrom {
    policies: Rc<Schema>,
    names: Rc<crate::names::Names>,
    admitted: Rc<Vec<(crate::ids::SchemaVersionId, JazzSchema)>>,
    owner: Rc<Schema>,
    owner_version: crate::ids::SchemaVersionId,
}

impl GovernedFrom {
    fn same_as(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.policies, &other.policies)
            && Rc::ptr_eq(&self.names, &other.names)
            && Rc::ptr_eq(&self.admitted, &other.admitted)
            && Rc::ptr_eq(&self.owner, &other.owner)
            && self.owner_version == other.owner_version
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    #[inline]
    fn e2ee_hooks(&self) -> Option<&Rc<dyn crate::e2ee::E2eeHooks>> {
        #[cfg(feature = "e2ee-client")]
        {
            self.e2ee.as_ref()
        }
        #[cfg(not(feature = "e2ee-client"))]
        {
            None
        }
    }

    /// Delete up to `budget` large-value nodes no cell or branch references.
    /// A pass runs only when one could find work: a row changed since the
    /// last pass that emptied the queue, or an upload was dropped.
    async fn reclaim_large_values(
        &self,
        conn: &Storage<Driver>,
        budget: usize,
    ) -> Result<usize, Error> {
        if conn
            .total_changes()
            .await
            .ok()
            .is_some_and(|at| self.reclaimed_at.get() == Some(at))
            && self.upload_cleanup.borrow().is_empty()
        {
            return Ok(0);
        }
        self.reclaimed_at.set(None);
        self.release_dropped_uploads(conn).await?;
        // The commits yet to settle name trees they still need. They are
        // read back as the store gets its upstream: until then nothing is
        // reclaimed.
        let pending = self.pending.borrow().clone();
        if pending.is_none() && self.has_pending_commits().await? {
            return Ok(0);
        }
        // Most changed rows hold no large value: then the pass would find
        // nothing, so it doesn't open its transaction.
        if !crate::large::reclaim_pending(conn).await? {
            if conn.is_autocommit() {
                self.reclaimed_at.set(conn.total_changes().await.ok());
            }
            return Ok(0);
        }
        let unsaved = match &pending {
            Some(pending) => self.unsaved_roots(pending).await?,
            None => Default::default(),
        };
        #[cfg(any(test, feature = "testing"))]
        self.reclaim_passes.set(self.reclaim_passes.get() + 1);
        let deleted = conn
            .scope("reclaim", async |conn| {
                crate::large::reclaim_unnamed(conn, &self.chunks, budget, |root| {
                    unsaved.contains(root)
                        || pending
                            .as_ref()
                            .is_some_and(|pending| pending.borrow().names_root(root))
                })
                .await
            })
            .await?;
        // A pass inside an open transaction may yet roll back, and one
        // that ran out of budget left work queued: both run again.
        if conn.is_autocommit() && !crate::large::reclaim_queued(conn).await? {
            self.reclaimed_at.set(conn.total_changes().await.ok());
        }
        Ok(deleted)
    }

    fn publish_schema(&self) {
        self.published_versions
            .replace(Some(self.governed_versions()));
        self.published_schema.replace(self.owner());
    }

    fn session_control(&self, control: sync::SessionControl) {
        if let Some(_lease) = self.operation.try_lock() {
            for queued in self.session_controls.take() {
                queued.apply(self);
            }
            control.apply(self);
        } else {
            self.session_controls.borrow_mut().push(control);
        }
    }

    async fn acquire_operation(&self) -> futures::lock::MutexGuard<'_, ()> {
        let lease = self.operation.lock().await;
        self.drain_released_reads();
        for control in self.session_controls.take() {
            control.apply(self);
        }
        self.seq.set(self.seq.get().max(self.seed_floor.get()));
        self.prior_seq.set(self.seq.get());
        self.prior_hold.set(self.shard.borrow().lowest_hold());
        self.prior_served.set(self.served_through());
        self.prior_ack_point.set(
            self.held_acks
                .borrow()
                .as_ref()
                .map_or(0, |acks| acks.issued),
        );
        lease
    }

    fn without_overlay(&self) -> &Self {
        self.settle_overlay();
        self
    }

    fn release_read(&self, read: sync::ReadCleanup) {
        if let Some(_lease) = self.operation.try_lock() {
            read.release(self);
        } else {
            let unsubscribe = matches!(read, sync::ReadCleanup::Subscription { .. });
            self.released_reads.borrow_mut().push(read);
            if unsubscribe {
                // The current operation might have already drained read cleanup.
                self.wakes.wake_now();
            }
        }
    }

    fn drain_released_reads(&self) {
        for read in self.released_reads.take() {
            read.release(self);
        }
    }
}

struct Batch {
    kind: BatchKind,
    reads_state: Rc<RefCell<TransactionReads>>,
    ops: Vec<PreparedWrite>,
    /// The rows `ops` write, by stored table: a later staged write's
    /// evidence (see [`Db::in_overlay`]). Shared with that write's check
    /// rather than copied, so a stage costs the same however many writes
    /// came before it.
    rows: Arc<GroundedRows>,
    /// The rows `ops` inserted fresh, by stored table: what a later staged
    /// write's `InsertedByThisTransaction` holds for (see
    /// [`Db::in_overlay`]).
    inserted: Arc<InsertedRows>,
    /// The check of each row's first write in `ops`, by stored table and
    /// row: the policy a later staged write to that row continues, so
    /// staging decides the row by its first write as the commit and the
    /// authority do (SPEC 7).
    first_checks: HashMap<(String, [u8; 16]), Vec<DeferredCheck>>,
    /// What the batch's partial large-value updates built: descriptors
    /// derived from stored trees and the nodes consolidations prepared,
    /// trusted and stored whenever the staged writes apply.
    edits: LargeEdits,
    /// Leases of the streamed values the batch's writes hold: their chunks
    /// stay until the batch commits or is dropped.
    uploads: Vec<crate::db::large_ops::UploadLease>,
    /// The claims its session writes were staged with: its upload carries
    /// these, not whatever its author's claims are by the time it commits
    /// (another handle acting for the same user may have registered
    /// others meanwhile).
    claims: Option<BTreeMap<String, Value>>,
    /// The session its session writes run as: every one names it, with
    /// `claims` (a batch is one session's, so its upload acts as one).
    session: Option<AuthorSubject>,
    /// The companion rows its sealed writes staged, told to the encryption
    /// hooks if the batch goes without committing them.
    companions: e2ee_write::StagedCompanions,
}

/// Per-batch identity and admission order; an old future never observes a reused ID.
#[derive(Default)]
struct TransactionReads {
    queue: VecDeque<Rc<TransactionReadTicket>>,
    closed: bool,
}

impl TransactionReads {
    fn take_wakers(&self) -> Vec<Waker> {
        self.queue
            .iter()
            .filter_map(|ticket| ticket.waker.borrow_mut().take())
            .collect()
    }
}

/// Keep at most the current task's waker for each admitted read.
#[derive(Default)]
struct TransactionReadTicket {
    waker: RefCell<Option<Waker>>,
}

struct TransactionRead {
    state: Rc<RefCell<TransactionReads>>,
    ticket: Rc<TransactionReadTicket>,
    ledger: bool,
}

impl TransactionRead {
    fn is_first(&self, state: &TransactionReads) -> bool {
        state
            .queue
            .front()
            .is_some_and(|ticket| Rc::ptr_eq(ticket, &self.ticket))
    }

    async fn wait_turn(&self) {
        // The enclosing poll checks the batch lifetime and registers our waker.
        std::future::poll_fn(|_| {
            if self.is_first(&self.state.borrow()) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }
}

impl Drop for TransactionRead {
    fn drop(&mut self) {
        let wakers = {
            let mut state = self.state.borrow_mut();
            let wakers = state.take_wakers();
            state
                .queue
                .retain(|ticket| !Rc::ptr_eq(ticket, &self.ticket));
            wakers
        };
        for waker in wakers {
            waker.wake();
        }
    }
}

fn close_transaction_reads(state: &Rc<RefCell<TransactionReads>>) {
    let wakers = {
        let mut state = state.borrow_mut();
        state.closed = true;
        state.take_wakers()
    };
    for waker in wakers {
        waker.wake();
    }
}

#[derive(Default)]
pub(crate) struct LargeEdits {
    derived: Vec<jazz_types::large_values::LargeValueRef>,
    pending_nodes: Vec<Rc<jazz_types::large_values::PreparedLargeValue>>,
}

/// An admitted read's boundary in the batch's append-only staging buffers.
/// Capturing lengths retains no copy of unrelated staged writes.
#[derive(Clone, Copy, PartialEq, Eq)]
struct BatchPrefix {
    ops: usize,
    derived: usize,
    pending_nodes: usize,
}

impl Batch {
    /// The rows the batch writes, by id.
    fn rows(&self) -> Vec<[u8; 16]> {
        self.ops
            .iter()
            .filter_map(|op| op.op.row())
            .map(|row| *row.0.as_bytes())
            .collect()
    }
    fn snapshot(&self) -> Option<(Pos, Rc<[u64]>)> {
        match &self.kind {
            BatchKind::Mergeable => None,
            BatchKind::Serializable { snapshot, own, .. } => Some((*snapshot, own.clone())),
        }
    }

    fn prefix(&self) -> BatchPrefix {
        BatchPrefix {
            ops: self.ops.len(),
            derived: self.edits.derived.len(),
            pending_nodes: self.edits.pending_nodes.len(),
        }
    }

    /// Drops what a failed sealed stage added, its companions' ops
    /// included.
    fn restore_prefix(&mut self, prefix: BatchPrefix) {
        self.ops.truncate(prefix.ops);
        self.restore_edits(prefix);
    }

    /// Drops the edits a failed stage added. Not `ops`: a stage pushes its
    /// op only once it succeeded, so ops past `prefix.ops` are other
    /// stages' of the same transaction, made while this one awaited.
    fn restore_edits(&mut self, prefix: BatchPrefix) {
        self.edits.derived.truncate(prefix.derived);
        self.edits.pending_nodes.truncate(prefix.pending_nodes);
    }
}

enum BatchKind {
    Mergeable,
    /// Serializable: reads see the store as of `snapshot` plus the batch's
    /// own writes; each read's snapshot result is kept for validation.
    /// On a client the first successful read pins the snapshot: the
    /// authority's state for an answered remote read, or the replica's
    /// known cut for a LocalOnly read or a LocalFirst offline fallback.
    Serializable {
        snapshot: Pos,
        reads: Vec<ReadRecord>,
        pinned: bool,
        /// A supplied cut predates admission and requires history permission checks.
        supplied: bool,
        /// On a client, its own commits still unsettled at begin: the
        /// snapshot includes them (reads see what this client wrote).
        own: Rc<[u64]>,
    },
}

/// One read of a serializable transaction: what it returned (row ids and
/// versions) at the snapshot, re-checked at commit.
struct ReadRecord {
    prepared: PreparedQuery,
    include_deleted: bool,
    /// The view it read through.
    through: ReadThrough,
    rows: Vec<(RowUuid, sync::Rank)>,
}

/// The view a transaction's read goes through: the root view, or a branch
/// view, resolved (`view`) and as the reader named it (`source`, for the
/// authority to resolve again).
#[derive(Clone, Debug)]
struct ReadThrough {
    view: Option<View>,
    source: ReadViewSourceSpec,
}

/// An upload the authority refused: the node and local seq of the commit
/// that wrote it (this store's, or a relayed session's), why, and whether
/// it was a serializable transaction.
#[derive(Debug, Clone)]
pub struct UpstreamRejection {
    pub writer: [u8; 16],
    pub seq: u64,
    pub error: Error,
    pub serializable: bool,
    /// The rows the refused commit wrote, once each, by the writer's
    /// table names: the writer's own, so a report may name them.
    pub rows: Vec<RejectedRow>,
}

/// A row a refused commit wrote: its table, by the name the schema gives
/// it, and its id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedRow {
    pub table: String,
    pub row: RowUuid,
}

fn conflict(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::TransactionConflict, message)
}

/// A read row's version: its table, row, position and writer, when the
/// read carried it.
type ReadVersion = (Arc<str>, RowUuid, Pos, Option<Arc<[u8]>>);

/// An aggregate row as a serializable read records it: its group (the row
/// id the read gives it) and every value it computed, so the authority's
/// re-run matches only while the aggregate's values are unchanged.
fn aggregate_read_id(row: &CurrentRow) -> RowUuid {
    let mut hasher = jazz_types::sha256::Hasher::new();
    hasher.update(b"jazz serializable aggregate read v1\0");
    hasher.update(row.id.0.as_bytes());
    let cells = postcard::to_allocvec(&*row.cells).expect("encode aggregate values");
    hasher.update(&(cells.len() as u64).to_be_bytes());
    hasher.update(&cells);
    let digest = hasher.finalize();
    RowUuid::from_bytes(digest.as_bytes()[..16].try_into().expect("16 bytes"))
}

fn versions(rows: &[CurrentRow]) -> Vec<ReadVersion> {
    rows.iter()
        .map(|row| (row.table.clone(), row.id, row.seq, row.writer.clone()))
        .collect()
}

/// The versions of a relation tree's child rows, depth first.
fn child_versions(node: &ResultNode, out: &mut Vec<ReadVersion>) {
    for relation in node.relations.values() {
        if let ResultRelation::Array(children) = relation {
            for child in children {
                out.push((
                    child.row.table.clone(),
                    child.row.id,
                    child.row.seq,
                    child.row.writer.clone(),
                ));
                child_versions(child, out);
            }
        }
    }
}

impl Table {
    fn stored_branch_selector(&self, branch: BranchSelector) -> BranchSelector {
        BranchSelector {
            values: branch
                .values
                .into_iter()
                .map(|(name, value)| (self.stored_name(&name).to_owned(), value))
                .collect(),
        }
    }

    fn stored_exact_write_target(&self, target: ExactWriteTarget) -> ExactWriteTarget {
        match target {
            ExactWriteTarget::Root => ExactWriteTarget::Root,
            ExactWriteTarget::Branch(branch) => {
                ExactWriteTarget::Branch(self.stored_branch_selector(branch))
            }
        }
    }

    fn stored_write_target(&self, target: WriteTarget) -> WriteTarget {
        match target {
            WriteTarget::Root => WriteTarget::Root,
            WriteTarget::BranchView { head, base } => WriteTarget::BranchView {
                head: self.stored_branch_selector(head),
                base: base.map(|base| match base {
                    BranchViewBase::Current(branch) => {
                        BranchViewBase::Current(self.stored_branch_selector(branch))
                    }
                    BranchViewBase::Snapshot { branch, snapshot } => BranchViewBase::Snapshot {
                        branch: self.stored_branch_selector(branch),
                        snapshot,
                    },
                }),
            },
        }
    }
}

impl StagedOp {
    fn by_stored_names(self, table: &Table) -> Self {
        let cells = |values: BTreeMap<String, Value>| {
            values
                .into_iter()
                .map(|(name, value)| (table.stored_name(&name).to_owned(), value))
                .collect()
        };
        let name = table.stored.clone();
        match self {
            Self::Insert(_, values, mut options) => {
                options.target = table.stored_exact_write_target(options.target);
                Self::Insert(name, cells(values), options)
            }
            Self::Update(_, row, values, mut options) => {
                options.target = table.stored_write_target(options.target);
                Self::Update(name, row, cells(values), options)
            }
            Self::Upsert(_, row, values, created, mut options) => {
                options.target = table.stored_write_target(options.target);
                // A local upsert's created cells (the ones the encryption
                // hooks sealed for a created row) are named as its cells.
                Self::Upsert(name, row, cells(values), cells(created), options)
            }
            Self::Delete(_, row, mut options) => {
                options.target = table.stored_write_target(options.target);
                Self::Delete(name, row, options)
            }
            Self::Restore(_, row, values, mut options) => {
                options.target = table.stored_exact_write_target(options.target);
                Self::Restore(name, row, values.map(cells), options)
            }
            Self::Move(_, from, to, row) => Self::Move(
                name,
                table.stored_branch_selector(from),
                table.stored_branch_selector(to),
                row,
            ),
        }
    }
}

impl WriteTable {
    fn column_name<'a>(&'a self, stored: &'a str) -> &'a str {
        self.source
            .by_stored_column(stored)
            .map_or(stored, |column| &column.name)
    }
}

impl StagedOp {
    fn identity(&self) -> Option<WriteIdentity> {
        match self {
            StagedOp::Insert(.., o) => Some(o.identity.clone()),
            StagedOp::Update(.., o) => Some(o.identity.clone()),
            StagedOp::Upsert(.., o) => Some(o.identity.clone()),
            StagedOp::Delete(.., o) => Some(o.identity.clone()),
            StagedOp::Restore(.., o) => Some(o.identity.clone()),
            StagedOp::Move(..) => None,
        }
    }

    /// The write's provenance author when it is not the database's own: a
    /// trusted session's, or an attribution.
    fn author(&self) -> Option<AuthorSubject> {
        match self.identity()? {
            WriteIdentity::Session(author, _) | WriteIdentity::Attribution(author)
                if author != AuthorSubject::SYSTEM =>
            {
                Some(author)
            }
            _ => None,
        }
    }

    /// The write's explicit provenance timestamp, if it names one.
    fn updated_at_ms(&self) -> Option<u64> {
        match self {
            StagedOp::Insert(.., o) => o.updated_at_ms,
            StagedOp::Update(.., o) => o.updated_at_ms,
            StagedOp::Upsert(.., o) => o.updated_at_ms,
            StagedOp::Delete(.., o) => o.updated_at_ms,
            StagedOp::Restore(.., o) => o.updated_at_ms,
            StagedOp::Move(..) => None,
        }
    }

    /// Whether the write is a trusted session's: its policies are checked
    /// as that session at the authority.
    fn is_session(&self) -> bool {
        matches!(
            self.identity(),
            Some(WriteIdentity::Session(author, _))
                if author != AuthorSubject::SYSTEM
        )
    }

    /// The claims a session write is checked with.
    fn session_claims(&self) -> Option<SessionClaims> {
        match self.identity()? {
            WriteIdentity::Session(_, claims) => Some(claims),
            _ => None,
        }
    }

    /// Attribute the write to `author`: as its session, with that
    /// session's claims (`session`), whose policies apply, or as
    /// provenance only.
    fn attribute(&mut self, author: AuthorSubject, session: Option<SessionClaims>) {
        let identity = match session {
            Some(claims) => WriteIdentity::Session(author, claims),
            None => WriteIdentity::Attribution(author),
        };
        match self {
            StagedOp::Insert(.., o) => o.identity = identity,
            StagedOp::Update(.., o) => o.identity = identity,
            StagedOp::Upsert(.., o) => o.identity = identity,
            StagedOp::Delete(.., o) => o.identity = identity,
            StagedOp::Restore(.., o) => o.identity = identity,
            StagedOp::Move(..) => {}
        }
    }

    fn table(&self) -> &str {
        match self {
            StagedOp::Insert(t, ..)
            | StagedOp::Update(t, ..)
            | StagedOp::Upsert(t, ..)
            | StagedOp::Delete(t, ..)
            | StagedOp::Restore(t, ..)
            | StagedOp::Move(t, ..) => t,
        }
    }

    fn row(&self) -> Option<RowUuid> {
        match self {
            StagedOp::Insert(_, _, opts) => opts.row_id,
            StagedOp::Update(_, r, ..)
            | StagedOp::Upsert(_, r, ..)
            | StagedOp::Delete(_, r, _)
            | StagedOp::Restore(_, r, ..)
            | StagedOp::Move(_, _, _, r) => Some(*r),
        }
    }
}

impl<Driver: SqlConnection + Send> Store<Driver> {
    /// Re-apply a staged write unchecked, keeping its provenance.
    async fn apply(
        &self,
        op: &PreparedWrite,
        seq: u64,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<WriteHandle, Error> {
        let who = op.op.author().map_or(Who::Local, Who::Attributed);
        self.apply_as(op, who, seq, None, retention).await
    }

    /// Wall-clock Unix ms (or the one a test set).
    fn now_ms(&self) -> i64 {
        self.clock_for_test.get().unwrap_or_else(|| {
            web_time::SystemTime::now()
                .duration_since(web_time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as i64)
        })
    }

    /// The clock commit HLCs read (Unix ms): this store's configured clock
    /// (`DbConfig::with_clock`), or the one a test set.
    fn hlc_clock_ms(&self) -> u64 {
        self.clock_for_test
            .get()
            .map_or_else(|| (self.clock)(), |ms| ms.max(0) as u64)
    }

    /// The next commit HLC: after every one this store gave or saw, and
    /// not before its wall clock.
    fn next_hlc(&self) -> u64 {
        let next = self.peek_hlc();
        self.hlc_last.set(next);
        next
    }

    /// The HLC a commit begun now would take ([`Store::next_hlc`]).
    fn peek_hlc(&self) -> u64 {
        // Past the last a pending `_clock` holds, commits share it and order by
        // writer and tx.
        self.hlc_last
            .get()
            .saturating_add(1)
            .max(shard::hlc(self.hlc_clock_ms()))
            .min(sync::MAX_SEQ)
    }

    /// `seen` as this store counts an HLC it was sent: no further ahead
    /// than [`HLC_SKEW_MS`] past its own clock, and never past the last a
    /// pending `_clock` holds.
    fn bounded_hlc(&self, seen: u64) -> u64 {
        let ceiling = shard::hlc(self.hlc_clock_ms().saturating_add(HLC_SKEW_MS));
        seen.min(ceiling).min(sync::MAX_SEQ)
    }

    /// Hold this store's HLC past one it received (a position or a commit
    /// clock), so a commit it makes after seeing that orders after it. A
    /// received HLC counts no further ahead than [`HLC_SKEW_MS`] past this
    /// store's wall clock: a writer's clock far ahead cannot carry this
    /// store's commits with it.
    fn observe_hlc(&self, seen: u64) {
        self.hlc_last
            .set(self.hlc_last.get().max(self.bounded_hlc(seen)));
    }

    /// The seq a new local commit takes ([`Store::next_seq`]). It is above
    /// every seq this store committed, so on a replica an `own_order` entry
    /// already there is stale, left by a commit at it that never happened
    /// (a write that failed, or whose upload record did): the new commit
    /// must not inherit its HLC or its writer id.
    fn fresh_seq(&self) -> u64 {
        let seq = self.next_seq();
        if self.me.get() != sync::ACCEPTED {
            self.own_order.borrow_mut().remove(&seq);
        }
        seq
    }

    /// Give commit `seq` its HLC if it has none yet: its writes are at it,
    /// written by this store's node as tx `seq`.
    fn stamp_commit(&self, seq: u64, origin: Option<([u8; 16], u64)>) {
        if self.me.get() == sync::ACCEPTED {
            return;
        }
        // A commit made under a thin client's id is kept under it: a relay
        // uploads it so, so a resend of it anywhere gets its fate (SPEC 8
        // §8.14).
        if origin.is_some() || !self.own_order.borrow().contains_key(&seq) {
            let hlc = self.next_hlc();
            let (node, tx) = origin.unwrap_or((*self.identity.node.as_bytes(), seq));
            self.own_order.borrow_mut().insert(seq, (hlc, node, tx));
        }
    }

    /// Commit `seq`'s HLC, or the one a commit begun now would take.
    fn commit_hlc(&self, seq: u64) -> u64 {
        self.own_order
            .borrow()
            .get(&seq)
            .map_or_else(|| self.peek_hlc(), |order| order.0)
    }

    /// Commit `seq`'s writer, as history keeps it (`_writer`).
    fn own_writer(&self, seq: u64) -> Vec<u8> {
        match self.own_order.borrow().get(&seq) {
            Some(&(_, node, tx)) => sync::writer_bytes(node, tx),
            None => sync::writer_bytes(*self.identity.node.as_bytes(), seq),
        }
    }

    /// Which of this store's own commits (on a relay, or of the session
    /// commits it carries) wrote version `at`: by its writer, or with none
    /// given, the latest in order at its position.
    fn own_seq_at(&self, at: sync::Rank) -> Option<u64> {
        let (pos, writer) = at;
        if pos.accepted() || self.me.get() == sync::ACCEPTED {
            return None;
        }
        self.own_order
            .borrow()
            .iter()
            .filter(|(_, order)| {
                order.0 == pos.seq
                    && writer.is_none_or(|(node, tx)| (order.1, order.2) == (node, tx))
            })
            .max_by_key(|(_, order)| **order)
            .map(|(seq, _)| *seq)
    }

    /// Apply `op`, a write this store authors as `who`, at `seq`: its
    /// large values chunked and its counter changes resolved first.
    async fn apply_authored(
        &self,
        op: &mut PreparedWrite,
        who: Who,
        seq: u64,
        origin: Option<([u8; 16], u64)>,
    ) -> Result<WriteHandle, Error> {
        let edits = self.chunk_large_cells(op).await?;
        self.counter_deltas(op).await?;
        self.derived.borrow_mut().extend(edits.derived);
        self.pending_nodes.borrow_mut().extend(edits.pending_nodes);
        let applied = self.apply_as(op, who, seq, origin, None).await;
        self.clear_derived();
        applied
    }

    /// Apply one write as `who`: policies apply for a session identity.
    async fn apply_as(
        &self,
        prepared: &PreparedWrite,
        who: Who,
        seq: u64,
        origin: Option<([u8; 16], u64)>,
        retention: Option<&BTreeSet<String>>,
    ) -> Result<WriteHandle, Error> {
        let op = &prepared.op;
        if self.deferred.borrow().is_some() && !self.core_merge_write.get() {
            let (writes, resolution) = self.unit_shape.get();
            self.unit_shape.set((writes + 1, resolution));
        }
        let author = match &who {
            Who::Session(principal) => principal.author,
            Who::Attributed(author) => *author,
            Who::Local => self.stamp_author(),
        };
        let now = self.now_ms();
        if let Some(session) = self.checked(&who) {
            Self::admit_session_write(op, session.author, now)?;
        }
        let (last_seq, last_at) = self.last_stamp.get();
        let at = if seq == last_seq {
            last_at
        } else {
            now.max(last_at.saturating_add(1))
        };
        self.last_stamp.set((seq, at));
        // An explicit timestamp (a backfill) stamps this write alone; the
        // clock's monotonic stamps go on.
        let at = op.updated_at_ms().map_or(at, |ms| ms as i64);
        self.stamp_commit(seq, origin);
        let stamp = Stamp {
            at,
            author: self.author_code(&author_key(&author)).await?,
        };
        let stored = &prepared.layout.table.stored;
        let prune = retention.map_or_else(
            || self.retention_of(self.owner_version.get()).contains(stored),
            |tables| tables.contains(stored),
        );
        self.apply_op(prune, &stamp, prepared, who, seq).await
    }

    /// What the authority refuses of a session's write before any policy
    /// runs (SPEC 7, INV-RLS-15; SPEC 3, INV-TX-7): every write by an
    /// anonymous identity, and an explicit timestamp more than
    /// [`SKEW_TOLERANCE_MS`] ahead of the authority's clock, which would
    /// stamp provenance in the future.
    fn admit_session_write(op: &StagedOp, session: AuthorSubject, now: i64) -> Result<(), Error> {
        if session.is_anonymous() {
            return Err(denied("anonymous identities cannot write"));
        }
        if let Some(at) = op.updated_at_ms()
            && at as i64 > now.saturating_add(SKEW_TOLERANCE_MS)
        {
            return Err(rejected_for(
                Reason::ClientClockTooFarAhead,
                format!(
                    "{CLIENT_CLOCK_TOO_FAR_AHEAD}: the write's timestamp is {}ms ahead of the authority's clock",
                    at as i64 - now
                ),
            ));
        }
        Ok(())
    }

    fn prepare_write(&self, schema: Rc<Schema>, op: StagedOp) -> Result<PreparedWrite, Error> {
        let source = schema.table(op.table())?;
        // Validate the caller's vocabulary before translating it. In
        // particular, a physical column name is not an alias a caller may
        // use to bypass the source version's declared columns.
        let cells = match &op {
            StagedOp::Insert(_, cells, _)
            | StagedOp::Update(_, _, cells, _)
            | StagedOp::Upsert(_, _, cells, _, _)
            | StagedOp::Restore(_, _, Some(cells), _) => Some(cells),
            _ => None,
        };
        if let Some(cells) = cells {
            self.validate_named_cells(
                source,
                cells.iter().map(|(name, value)| (name.as_str(), value)),
            )?;
        }
        let layout = self.write_layout(&schema, source);
        let op = if schema.stored_names {
            op
        } else {
            op.by_stored_names(source)
        };
        Ok(PreparedWrite { op, layout })
    }

    fn write_layout(&self, schema: &Rc<Schema>, source: &Table) -> Rc<WriteTable> {
        let version = if Rc::ptr_eq(schema, &self.owner()) {
            self.owner_version.get()
        } else {
            schema.version
        };
        let mut cached = self.write_layouts.borrow_mut();
        // Two views with the same structural version can have different permissions.
        let layouts = match &mut *cached {
            Some(layouts) if Rc::ptr_eq(&layouts.schema, schema) && layouts.version == version => {
                layouts
            }
            other => other.insert(WriteLayouts {
                schema: schema.clone(),
                version,
                tables: HashMap::new(),
            }),
        };
        if let Some(layout) = layouts.tables.get(&source.name) {
            return layout.clone();
        }
        let mut table = source.physical();
        if table.branch_key_names.is_empty() {
            table.branch_key_names = source.branch_by.clone();
        }
        let layout = Rc::new(WriteTable {
            table,
            source: source.clone(),
            version,
            stored_names: schema.stored_names,
            policies: schema.clone(),
        });
        layouts.tables.insert(source.name.clone(), layout.clone());
        layout
    }

    /// Received and persisted commits already name storage identities and
    /// carry the writer's defaults. They never pass through logical renaming.
    fn admit_stored_write(&self, schema: Rc<Schema>, op: StagedOp) -> Result<PreparedWrite, Error> {
        debug_assert!(schema.stored_names);
        self.prepare_write(schema, op)
    }

    async fn apply_op(
        &self,
        prune: bool,
        stamp: &Stamp,
        prepared: &PreparedWrite,
        who: Who,
        seq: u64,
    ) -> Result<WriteHandle, Error> {
        let write = &*prepared.layout;
        match prepared.op.clone() {
            StagedOp::Insert(_, c, o) => {
                let target = Target::exact(&o.target);
                self.insert(
                    stamp,
                    write,
                    c,
                    Cells::Authored,
                    o.row_id,
                    &target,
                    who,
                    seq,
                )
                .await
            }
            StagedOp::Update(_, r, c, o) => {
                let target = Target::of(&o.target, self).await?;
                self.update(prune, stamp, write, r, c, &target, who, seq)
                    .await
            }
            StagedOp::Upsert(_, r, c, created, o) => {
                let target = Target::of(&o.target, self).await?;
                self.upsert(prune, stamp, write, r, c, created, &target, who, seq)
                    .await
            }
            StagedOp::Delete(_, r, o) => {
                let target = Target::of(&o.target, self).await?;
                self.delete(prune, stamp, write, r, &target, who, seq).await
            }
            StagedOp::Restore(_, r, c, o) => {
                let target = Target::exact(&o.target);
                self.restore(
                    prune,
                    stamp,
                    write,
                    r,
                    c,
                    Cells::Authored,
                    &target,
                    who,
                    seq,
                )
                .await
            }
            StagedOp::Move(_, from, to, r) => {
                self.move_row(prune, stamp, write, from, to, r, seq).await
            }
        }
    }

    /// Apply staged writes at `seq`, each under the schema that staged it.
    /// Ops from `checked` on are checked as their own identity would be (a
    /// session's policies apply) instead of re-applied unchecked: how a
    /// newly staged write is validated.
    async fn apply_all_checking(
        &self,
        ops: &[PreparedWrite],
        checked: usize,
        seq: u64,
    ) -> Result<(), Error> {
        for (i, op) in ops.iter().enumerate() {
            if i < checked {
                self.apply(op, seq, None).await?;
            } else {
                let identity = op.op.identity().map_or(Who::Local, who);
                self.apply_as(op, identity, seq, None, None).await?;
            }
        }
        Ok(())
    }

    /// [`Store::apply_all_checking`] trusting and storing what a batch's partial
    /// large-value updates built.
    async fn apply_with_edits(
        &self,
        ops: &[PreparedWrite],
        edits: &LargeEdits,
        checked: usize,
        seq: u64,
    ) -> Result<(), Error> {
        self.derived
            .borrow_mut()
            .extend(edits.derived.iter().cloned());
        self.pending_nodes
            .borrow_mut()
            .extend(edits.pending_nodes.iter().cloned());
        let result = self.apply_all_checking(ops, checked, seq).await;
        self.clear_derived();
        result
    }

    /// On a replica, the newest version of `row` the authority settled.
    async fn settled_seq(&self, table: &str, row: RowUuid) -> Result<Option<u64>, Error> {
        let sql = format!(
            "SELECT MAX(_clock) FROM {} WHERE id = ?1 AND _clock >= 0 AND _clock < {}",
            quote(table),
            sync::band_start(sync::PENDING)
        );
        self.conn
            .cached_row(&sql, [row.0.as_bytes().to_vec()], |r| {
                r.get::<_, Option<i64>>(0)
            })
            .await
            .map(|seq| seq.map(|seq| seq as u64))
            .map_err(storage)
    }

    /// [`Self::newest_seq`] with its writer, when pending.
    async fn newest_version(&self, table: &str, row: RowUuid) -> Result<Option<sync::Rank>, Error> {
        let sql = format!(
            "SELECT _clock, _branch FROM {} WHERE id = ?1 ORDER BY _clock DESC LIMIT 1",
            quote(table)
        );
        let newest: Option<(i64, Vec<u8>)> = self
            .conn
            .cached_row(&sql, [row.0.as_bytes().to_vec()], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .await
            .optional()
            .map_err(storage)?;
        match newest {
            Some((t, key)) => Ok(Some(
                self.current_rank(table, row, &key, Pos::from_t(t)).await?,
            )),
            None => Ok(None),
        }
    }

    /// The newest committed version of `row` in stored table `table` on
    /// any branch.
    async fn newest_seq(&self, table: &str, row: RowUuid) -> Result<Option<Pos>, Error> {
        let sql = format!(
            "SELECT _clock FROM {} WHERE id = ?1 ORDER BY _clock DESC LIMIT 1",
            quote(table)
        );
        self.conn
            .cached_row(&sql, [row.0.as_bytes().to_vec()], |r| {
                Ok(Pos::from_t(r.get(0)?))
            })
            .await
            .optional()
            .map_err(storage)
    }
}

/// Staging and reading handle for one open batch, through one schema view.
pub struct TxRef<
    'a,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    db: &'a Db<Driver>,
    id: OpenTransactionId,
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    pub async fn begin_mergeable(&self, id: OpenTransactionId) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.begin(id, BatchKind::Mergeable)
    }

    /// A serializable transaction: snapshot reads, validated at commit.
    /// On a client the snapshot is the position its server served it
    /// complete through, plus its own unsettled commits: never positions it
    /// numbered itself, which would hold every authority version.
    pub async fn begin_serializable(&self, id: OpenTransactionId) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        let (snapshot, own) = {
            let inner = self.inner.without_overlay();
            let snapshot = match inner.client() {
                Some(client) => Pos::at(client.known),
                None => inner.frontier(),
            };
            (snapshot, inner.unsettled_own())
        };
        self.begin(
            id,
            BatchKind::Serializable {
                snapshot,
                reads: Vec::new(),
                pinned: !self.is_client(),
                own: own.into(),
                supplied: false,
            },
        )
    }

    /// Begin on an authority at an exact, externally captured position.
    /// Never substitute the current frontier for an unavailable snapshot.
    pub async fn begin_serializable_at(&self, id: OpenTransactionId, at: u64) -> Result<(), Error> {
        let _operation = self.write_operation().await;
        self.shard().close_snapshot_locked(at).await?;
        self.begin(
            id,
            BatchKind::Serializable {
                snapshot: Pos::at(at),
                pinned: true,
                reads: Vec::new(),
                own: Rc::default(),
                supplied: true,
            },
        )
    }

    fn begin(&self, id: OpenTransactionId, kind: BatchKind) -> Result<(), Error> {
        self.inner.without_overlay().require_mutation_admission()?;
        let mut batches = self.inner.batches.borrow_mut();
        if batches.contains_key(&id) {
            return Err(rejected(format!("transaction {id:?} is already open")));
        }
        batches.insert(
            id,
            Batch {
                kind,
                reads_state: Rc::default(),
                ops: Vec::new(),
                rows: Arc::default(),
                inserted: Arc::default(),
                first_checks: HashMap::new(),
                edits: LargeEdits::default(),
                uploads: Vec::new(),
                claims: None,
                session: None,
                companions: Default::default(),
            },
        );
        Ok(())
    }

    /// A fresh row id from this database's id source. Drawing one leaves
    /// an open transaction's overlay applied: a host draws one per staged
    /// insert, and undoing the overlay would make each stage replay the
    /// batch.
    pub fn next_row_id(&self) -> RowUuid {
        self.inner.ids.borrow_mut().next_row_id()
    }

    /// The deadlines (store-clock ms) a ledger read waiting for its
    /// transaction's own accepted commits asked its host to be woken at, in
    /// order. A white-box record: the host's wakes are deduplicated on the
    /// real clock (`Wakes`), so a test on the store's clock cannot observe
    /// them through the host.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn own_settle_wakes_for_test(&self) -> Vec<u64> {
        self.inner.own_settle_wakes.borrow().clone()
    }

    /// How many staged writes have been replayed into transaction overlays:
    /// staging a batch write by write replays each write at most once
    /// unless something else used the store in between.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn overlay_replays_for_test(&self) -> usize {
        // A peek: the store gate would undo the cached overlay.
        self.inner.overlay_replays.get()
    }

    /// What this store holds open between calls: anything a later call
    /// must find as it was left. A peek: the store gate would undo the
    /// overlay, so it is read without passing it. A store serving as a
    /// core must hold nothing between the calls it serves, so that it
    /// also runs on storage that cannot keep a transaction open (Durable
    /// Objects' `transactionSync`).
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn held_for_test(&self) -> Held {
        let inner = self.inner.as_ref();
        Held {
            overlay: inner.overlay.borrow().is_some(),
            open_batches: self.inner.batches.borrow().len(),
            sqlite_transaction: !inner.conn.is_autocommit(),
        }
    }

    /// How many times a staged write's check copied the evidence set it
    /// shares with its batch (see [`Batch::rows`]).
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn evidence_copies_for_test(&self) -> usize {
        self.inner.evidence_copies.get()
    }

    /// How many times a staged write copied the fresh-insert set it shares
    /// with its batch (see [`Batch::inserted`]).
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn inserted_copies_for_test(&self) -> usize {
        self.inner.inserted_copies.get()
    }

    /// The open transaction `id`, mergeable or serializable.
    pub fn tx_ref(&self, id: OpenTransactionId) -> TxRef<'_, Driver> {
        TxRef { db: self, id }
    }

    pub fn abandon_transaction_handle(&self, id: OpenTransactionId) -> Result<(), Error> {
        let batch = self
            .inner
            .batches
            .borrow_mut()
            .remove(&id)
            .ok_or_else(|| rejected(format!("transaction {id:?} is not open")))?;
        if let Some(_lease) = self.inner.operation.try_lock()
            && self
                .inner
                .overlay
                .borrow()
                .as_ref()
                .is_some_and(|overlay| overlay.batch == id)
        {
            self.inner.settle_overlay();
        }
        close_transaction_reads(&batch.reads_state);
        Ok(())
    }

    fn take_batch(&self, id: OpenTransactionId) -> Result<Batch, Error> {
        self.inner.without_overlay().require_mutation_admission()?;
        let batch = self
            .inner
            .batches
            .borrow_mut()
            .remove(&id)
            .ok_or_else(|| rejected(format!("transaction {id:?} is not open")))?;
        // Refuse before publication, and wake futures only after releasing Store.
        let unfinished = !batch.reads_state.borrow().queue.is_empty();
        close_transaction_reads(&batch.reads_state);
        if unfinished {
            return Err(Error::new(
                ErrorCode::NotObserved,
                "transaction has unfinished reads",
            ));
        }
        Ok(batch)
    }

    async fn take_unheld_batch(
        &self,
        id: OpenTransactionId,
    ) -> Result<(Batch, futures::lock::MutexGuard<'_, ()>), Error> {
        let operation = self.write_operation().await;
        let batch = self.take_batch(id)?;
        let operation = self.wait_for_rows(operation, &batch.rows()).await?;
        Ok((batch, operation))
    }

    pub async fn commit_mergeable_handle(&self, id: OpenTransactionId) -> Result<TxReceipt, Error> {
        let (batch, _operation) = self.take_unheld_batch(id).await?;
        if !matches!(batch.kind, BatchKind::Mergeable) {
            return Err(rejected(format!("transaction {id:?} is not mergeable")));
        }
        self.commit_ops(batch, sync::Kind::Mergeable).await
    }

    /// Serializable commit: every row the batch writes must still be at a
    /// version at or before the snapshot, and every read must return the
    /// same rows at the same versions now as it did at the snapshot (this
    /// catches phantoms: rows that entered or left a predicate or window).
    /// The check and the apply run under one store borrow, so nothing can
    /// commit in between. An unfinished admitted read refuses and consumes the
    /// handle before any writes are published.
    pub async fn commit_serializable_handle(
        &self,
        id: OpenTransactionId,
    ) -> Result<TxReceipt, Error> {
        self.commit_serializable(id, false).await
    }

    /// [`Self::commit_serializable_handle`] for a transaction that only
    /// encrypts rows again, their values unchanged: a write made over it
    /// before the authority answers does not share its refusal.
    #[cfg(feature = "e2ee-client")]
    #[doc(hidden)]
    pub async fn commit_reseal_handle(&self, id: OpenTransactionId) -> Result<TxReceipt, Error> {
        self.commit_serializable(id, true).await
    }

    async fn commit_serializable(
        &self,
        id: OpenTransactionId,
        reseals: bool,
    ) -> Result<TxReceipt, Error> {
        let (batch, _operation) = self.take_unheld_batch(id).await?;
        let BatchKind::Serializable {
            snapshot,
            reads,
            own,
            ..
        } = &batch.kind
        else {
            return Err(rejected(format!("transaction {id:?} is not serializable")));
        };
        debug_assert!(!own.contains(&sync::RESEALS), "no commit is commit 0");
        // On a client the authority validates, against its own state; the
        // commit applies optimistically here meanwhile. A row the replica
        // already knows moved past the snapshot is a conflict now (with no
        // own writes still unsettled at the snapshot, whose landing seqs
        // only the authority can place).
        if self.is_client() {
            // A row a later local commit wrote (one not unsettled at begin)
            // changed since the snapshot: the authority gets that commit
            // first, so it would refuse this one too.
            // An own commit unsettled at begin counts wherever it landed.
            let landed = self.inner.without_overlay().own_landings(own).await?;
            {
                let inner = self.inner.without_overlay();
                for prepared in &batch.ops {
                    let op = &prepared.op;
                    if let Some(row) = op.row()
                        && inner
                            .newest_version(op.table(), row)
                            .await?
                            .is_some_and(|at| {
                                let ours = inner.own_seq_at(at).is_some_and(|tx| own.contains(&tx))
                                    || landed.values().any(|&landed| landed == at.0);
                                !(at.0.accepted() || ours)
                            })
                    {
                        return Err(conflict(
                            "row visible parent changed since transaction write was staged",
                        ));
                    }
                }
            }
            if own.is_empty() {
                let inner = self.inner.without_overlay();
                for prepared in &batch.ops {
                    let op = &prepared.op;
                    if let Some(row) = op.row()
                        && inner
                            .settled_seq(op.table(), row)
                            .await?
                            .is_some_and(|seq| Pos::at(seq) > *snapshot)
                    {
                        return Err(conflict(
                            "row visible parent changed since transaction write was staged",
                        ));
                    }
                }
            }
            // A read row the replica now holds at another version changed,
            // and the authority, which gets this replica's earlier writes
            // first, would refuse the commit too; so it is a conflict now.
            // A row read at an own unsettled commit's local version that now
            // holds a server version (or the version a relay with no server
            // settled it at) may only have settled: the authority decides
            // that one.
            {
                let inner = self.inner.without_overlay();
                for read in reads {
                    let spec = ReadSpec {
                        include_deleted: read.include_deleted,
                        view: read.through.view.clone(),
                        ..ReadSpec::default()
                    };
                    let now = inner.read_versions(&read.prepared, None, &spec).await?;
                    let changed = now.len() != read.rows.len()
                        || now.iter().zip(&read.rows).any(|(now, then)| {
                            now.0 != then.0
                                || (now.1 != then.1
                                    && !(inner.own_seq_at(then.1).is_some_and(|tx| {
                                        own.contains(&tx)
                                            && (now.1.0.accepted()
                                                || landed.get(&tx) == Some(&now.1.0))
                                    })))
                        });
                    if changed {
                        return Err(conflict(
                            "a row read by the transaction changed since its snapshot",
                        ));
                    }
                }
            }
            let reads = {
                let inner = self.inner.without_overlay();
                let reads = reads
                    .iter()
                    .map(|read| {
                        Ok(sync::WireRead {
                            version: *read
                                .prepared
                                .schema
                                .as_ref()
                                .map_or(inner.owner_version.get(), |schema| schema.version)
                                .as_bytes(),
                            query: read.prepared.query.clone(),
                            binding: read.prepared.binding.clone(),
                            include_deleted: read.include_deleted,
                            rows: read
                                .rows
                                .iter()
                                .map(|(row, at)| {
                                    let (by, seq) = inner.read_version(*at);
                                    (*row.0.as_bytes(), by, seq)
                                })
                                .collect(),
                            view: read.through.source.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                debug_assert!(snapshot.accepted(), "a snapshot is the authority's");
                reads
            };
            let kind = sync::Kind::Serializable {
                snapshot: snapshot.seq,
                reads,
                own: reseals
                    .then_some(sync::RESEALS)
                    .into_iter()
                    .chain(own.iter().copied())
                    .collect(),
            };
            return self.commit_ops(batch, kind).await;
        }
        {
            let inner = self.inner.without_overlay();
            for prepared in &batch.ops {
                let op = &prepared.op;
                if let Some(row) = op.row()
                    && inner
                        .newest_seq(op.table(), row)
                        .await?
                        .is_some_and(|at| at > *snapshot)
                {
                    return Err(conflict(
                        "row visible parent changed since transaction write was staged",
                    ));
                }
            }
            for read in reads {
                let spec = ReadSpec {
                    include_deleted: read.include_deleted,
                    view: read.through.view.clone(),
                    ..ReadSpec::default()
                };
                if inner.read_versions(&read.prepared, None, &spec).await? != read.rows {
                    return Err(conflict(
                        "a row read by the transaction changed since its snapshot",
                    ));
                }
            }
        }
        self.commit_ops(batch, sync::Kind::Mergeable).await
    }

    async fn commit_ops(&self, mut batch: Batch, kind: sync::Kind) -> Result<TxReceipt, Error> {
        crate::db::large_ops::renew_upload_leases(self.inner.without_overlay(), &batch.uploads)
            .await?;
        self.inner
            .without_overlay()
            .add_creator_members(&mut batch)
            .await?;
        let receipt = self
            .with_upload(async || self.commit_ops_now(&batch, kind).await)
            .await?;
        batch.companions.committed();
        Ok(receipt)
    }

    async fn commit_ops_now(&self, batch: &Batch, kind: sync::Kind) -> Result<TxReceipt, Error> {
        self.inner.without_overlay().require_mutation_admission()?;
        self.inner.refuse_held(&batch.rows())?;
        let ops = &batch.ops;
        let (seq, prior, mark) = {
            let inner = self.inner.without_overlay();
            let seq = inner.fresh_seq();
            let conn = inner.conn.clone();
            let mark = inner.changed.borrow().len();
            // Each write passed its check as it was staged, with the rows
            // staged before it as evidence. The commit grounds the unit's
            // end state as the authority will on upload (SPEC 7), so a unit
            // commits here exactly when the authority accepts it: a row the
            // unit deleted is no evidence, and rows can't ground each other
            // in a cycle.
            inner.cover_commit_seq().await?;
            inner.start_unit_heads();
            let applied = conn
                .db_scope("commit_batch", async || {
                    inner.defer_checks();
                    let applied = (async {
                        let () = inner.apply_with_edits(ops, &batch.edits, 0, seq).await?;
                        inner.finish_checks(seq).await.map_err(refused_at_commit)?;
                        inner.prune_unit_deletes().await
                    })
                    .await;
                    if applied.is_err() {
                        inner.abandon_checks();
                    }
                    applied
                })
                .await;
            if let Err(error) = applied {
                inner.changed.borrow_mut().truncate(mark);
                return Err(error);
            }
            let prior = inner.seq.get();
            if !ops.is_empty() || kind.validates_reads() {
                inner.seq.set(inner.seq.get().max(seq));
            }
            (seq, prior, mark)
        };
        // `commit_ops` holds the upload record and the commit in one SQLite
        // transaction and rolls both back on an error.
        // Each op travels by stored names, so one transaction may write
        // through views of several versions.
        let recorded = (async {
            let mut encoded = Vec::with_capacity(ops.len());
            for op in ops {
                encoded.push(self.inner.without_overlay().upload_op(op).await?);
            }
            let ops = encoded;
            {
                self.record_stored_upload(ops, seq, kind, None, batch.claims.clone(), None)
                    .await
            }
        })
        .await;
        if let Err(error) = recorded {
            let inner = self.inner.without_overlay();
            inner.seq.set(prior);
            inner.changed.borrow_mut().truncate(mark);
            return Err(error);
        }
        self.notify().await;
        Ok(TxReceipt(seq))
    }

    /// Run `read` over the batch's staged writes (plus `extra`, checked as
    /// its identity would be, its counter changes taken from what the
    /// batch sees). The staged writes are replayed into a savepoint, the
    /// overlay, which stays applied for the batch's next stage or read and
    /// is undone before anything else uses the store ([`Store`]): staging
    /// a batch write by write replays it once, not once per write. `extra`
    /// joins the overlay when it applies; `read` sees it and is undone.
    /// Serializable batches read through the snapshot cut, which also
    /// admits their own writes.
    async fn in_overlay<R>(
        &self,
        id: OpenTransactionId,
        extra: Option<&mut PreparedWrite>,
        read: impl AsyncFnOnce(&Store<Driver>, Option<Cut>) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let inner = self.inner.as_ref();
        let (extra_row, first_checks, staged, staged_rows, staged_inserts, ops, edits, snapshot) = {
            let batches = self.inner.batches.borrow();
            let batch = batches
                .get(&id)
                .ok_or_else(|| rejected(format!("transaction {id:?} is not open")))?;
            let staged = batch.ops.len();
            let extra_row = extra
                .as_deref()
                .and_then(|op| Some((op.op.table().to_owned(), *op.op.row()?.0.as_bytes())));
            let first_checks = extra_row
                .as_ref()
                .and_then(|key| batch.first_checks.get(key))
                .cloned()
                .unwrap_or_default();
            // A row is never evidence for its own check.
            let staged_rows = match extra.as_deref() {
                Some(op) => {
                    let mut rows = batch.rows.clone();
                    if let Some(row) = op.op.row() {
                        let stored = op.op.table();
                        if rows
                            .get(stored)
                            .is_some_and(|set| set.contains(row.0.as_bytes()))
                            && let Some(set) = Arc::make_mut(&mut rows).get_mut(stored)
                        {
                            set.remove(row.0.as_bytes());
                        }
                    }
                    rows
                }
                None => Arc::default(),
            };
            let staged_inserts = match extra.as_deref() {
                Some(_) => batch.inserted.clone(),
                None => Arc::default(),
            };
            let live = inner
                .overlay
                .borrow()
                .as_ref()
                .is_some_and(|overlay| overlay.batch == id && overlay.applied == staged);
            let ops = (!live).then(|| batch.ops.clone());
            let edits = LargeEdits {
                derived: batch.edits.derived.clone(),
                pending_nodes: batch.edits.pending_nodes.clone(),
            };
            (
                extra_row,
                first_checks,
                staged,
                staged_rows,
                staged_inserts,
                ops,
                edits,
                batch.snapshot(),
            )
        };
        let snapshot = match snapshot {
            Some((snapshot, own)) => Some(inner.serializable_cut(snapshot, &own).await?),
            None => None,
        };
        let own = inner.seq.get() + 1;
        inner.derived.borrow_mut().extend(edits.derived);
        inner.pending_nodes.borrow_mut().extend(edits.pending_nodes);
        if let Some(ops) = ops {
            inner.settle_overlay();
            inner.start_unit_heads();
            inner.conn.begin_savepoint("overlay")?;
            #[cfg(any(test, feature = "testing"))]
            {
                self.inner
                    .overlay_replays
                    .set(self.inner.overlay_replays.get() + ops.len());
            }
            let mark = inner.changed.borrow().len();
            if let Err(error) = inner.apply_all_checking(&ops, ops.len(), own).await {
                inner.clear_derived();
                inner.changed.borrow_mut().truncate(mark);
                inner.conn.end_savepoint("overlay", false)?;
                return Err(error);
            }
            inner.overlay.replace(Some(Overlay {
                batch: id,
                applied: staged,
                mark,
            }));
        }
        if let Err(error) = inner.conn.begin_savepoint("overlay_step") {
            inner.clear_derived();
            inner.settle_overlay();
            return Err(error);
        }
        let mark = inner.changed.borrow().len();
        // A step that is undone leaves no head rows behind.
        let heads = inner.inherited_heads.borrow().clone();
        let joins = extra.is_some();
        let mut first = Vec::new();
        let mut first_key = None;
        let applied = match extra {
            Some(op) => {
                (async {
                    let () = inner.counter_deltas(op).await?;
                    {
                        // The write continues the unit its batch staged so far:
                        // those writes passed their checks, so their rows are
                        // evidence for this one's (SPEC 7), as at the authority
                        // that receives the unit. The commit checks the whole unit.
                        inner.defer_checks();
                        if let Some(pending) = inner.deferred.borrow_mut().as_mut() {
                            pending.extend(first_checks);
                        }
                        let applied = (async {
                            let () = inner
                                .apply_all_checking(std::slice::from_ref(op), 0, own)
                                .await?;
                            if let Some(key) = &extra_row
                                && let Some(pending) = inner.deferred.borrow().as_ref()
                            {
                                first.extend(pending.iter().cloned());
                                first_key = Some(key.clone());
                            }
                            inner
                                .finish_checks_after(own, staged_rows, staged_inserts)
                                .await
                        })
                        .await;
                        if applied.is_err() {
                            inner.abandon_checks();
                        }
                        applied
                    }
                })
                .await
            }
            None => Ok(()),
        };
        inner.clear_derived();
        let result = (async {
            applied?;
            {
                let own = inner.own_rank(own);
                read(inner, snapshot.map(|cut| Cut { own, ..cut })).await
            }
        })
        .await;
        let keep = joins && result.is_ok();
        if !keep {
            inner.changed.borrow_mut().truncate(mark);
            *inner.inherited_heads.borrow_mut() = heads;
        }
        if let Err(error) = inner.conn.end_savepoint("overlay_step", keep) {
            inner.settle_overlay();
            return Err(error);
        }
        if keep && let Some(overlay) = inner.overlay.borrow_mut().as_mut() {
            overlay.applied += 1;
        }
        if keep
            && let Some(key) = first_key
            && !first.is_empty()
            && let Some(batch) = self.inner.batches.borrow_mut().get_mut(&id)
        {
            batch.first_checks.entry(key).or_insert(first);
        }
        result
    }

    /// Run `read` over the batch's writes staged before `prefix` was
    /// captured, so a read that waited (for authority coverage, or behind a
    /// cancelled read) does not see writes staged meanwhile. When nothing
    /// was staged since, this is [`Self::in_overlay`] and keeps its cached
    /// overlay; otherwise the prefix is replayed in a throwaway savepoint,
    /// which undoes the cached overlay, so the next stage replays the batch.
    async fn in_overlay_prefix<R>(
        &self,
        id: OpenTransactionId,
        prefix: BatchPrefix,
        read: impl AsyncFnOnce(&Store<Driver>, Option<Cut>) -> Result<R, Error>,
    ) -> Result<R, Error> {
        // Peek without the store gate, which would undo the cached overlay.
        let grown = self
            .inner
            .batches
            .borrow()
            .get(&id)
            .is_none_or(|batch| batch.prefix() != prefix);
        if !grown {
            return self.in_overlay(id, None, read).await;
        }
        let inner = self.inner.without_overlay();
        let (ops, edits, snapshot) = {
            let batches = self.inner.batches.borrow();
            let batch = batches
                .get(&id)
                .ok_or_else(|| rejected(format!("transaction {id:?} is not open")))?;
            let unavailable = || {
                Error::new(
                    ErrorCode::NotObserved,
                    "transaction staged prefix is no longer available",
                )
            };
            let ops = batch
                .ops
                .get(..prefix.ops)
                .ok_or_else(unavailable)?
                .to_vec();
            let edits = LargeEdits {
                derived: batch
                    .edits
                    .derived
                    .get(..prefix.derived)
                    .ok_or_else(unavailable)?
                    .to_vec(),
                pending_nodes: batch
                    .edits
                    .pending_nodes
                    .get(..prefix.pending_nodes)
                    .ok_or_else(unavailable)?
                    .to_vec(),
            };
            (ops, edits, batch.snapshot())
        };
        let snapshot = match snapshot {
            Some((snapshot, own)) => Some(inner.serializable_cut(snapshot, &own).await?),
            None => None,
        };
        let own = inner.seq.get() + 1;
        inner.conn.begin_savepoint("overlay")?;
        #[cfg(any(test, feature = "testing"))]
        {
            self.inner
                .overlay_replays
                .set(self.inner.overlay_replays.get() + ops.len());
        }
        let mark = inner.changed.borrow().len();
        let result = (async {
            inner.apply_with_edits(&ops, &edits, ops.len(), own).await?;
            {
                let own = inner.own_rank(own);
                read(inner, snapshot.map(|cut| Cut { own, ..cut })).await
            }
        })
        .await;
        inner.changed.borrow_mut().truncate(mark);
        inner.conn.end_savepoint("overlay", false)?;
        result
    }

    /// Refuse a session write into a batch staged as another session, or
    /// with other claims: the batch commits, and goes up, as one session.
    fn same_session(&self, id: OpenTransactionId, op: &StagedOp) -> Result<(), Error> {
        let Some(WriteIdentity::Session(author, claims)) =
            op.identity().filter(|_| op.is_session())
        else {
            return Ok(());
        };
        let batches = self.inner.batches.borrow();
        let Some(batch) = batches.get(&id) else {
            return Ok(());
        };
        match (batch.session, &batch.claims) {
            (Some(held), Some(held_claims)) if held != author || *held_claims != *claims => {
                Err(rejected(
                    "a transaction's session writes run as one session, with one set of claims",
                ))
            }
            _ => Ok(()),
        }
    }

    async fn stage(&self, id: OpenTransactionId, op: StagedOp) -> Result<(), Error> {
        self.stage_with_edits(id, op, LargeEdits::default()).await
    }

    async fn stage_op(&self, id: OpenTransactionId, mut op: PreparedWrite) -> Result<(), Error> {
        self.same_session(id, &op.op)?;
        // Validate against the overlay now, so errors surface at the call;
        // a counter write's change is from what the transaction sees.
        // The write's fresh inserts, for the batch's later writes' checks.
        let inserted = match self
            .in_overlay(id, Some(&mut op), async |inner, _| {
                Ok(std::mem::take(&mut *inner.unit_inserts.borrow_mut()))
            })
            .await
        {
            Ok(inserted) => inserted,
            Err(error) => return Err(self.serializable_write_conflict(id, &op, error).await),
        };
        let stored = match op.op.row() {
            Some(row) => Some((op.op.table().to_owned(), row)),
            None => None,
        };
        let staged_claims = match op.op.identity() {
            Some(WriteIdentity::Session(_, claims)) if op.op.is_session() => {
                Some((*claims).clone())
            }
            _ => None,
        };
        let mut batches = self.inner.batches.borrow_mut();
        let batch = batches
            .get_mut(&id)
            .ok_or_else(|| rejected("transaction is no longer open"))?;
        if batch.claims.is_none() && staged_claims.is_some() {
            batch.claims = staged_claims;
            batch.session = op.op.author();
        }
        if let Some((table, row)) = stored {
            Arc::make_mut(&mut batch.rows)
                .entry(table)
                .or_default()
                .insert(*row.0.as_bytes());
        }
        for (table, rows) in inserted {
            self.inner
                .inserted_mut(&mut batch.inserted)
                .entry(table)
                .or_default()
                .extend(rows);
        }
        batch.ops.push(op);
        Ok(())
    }

    /// A serializable write the store refuses for its row's state (an id
    /// taken, a row deleted) conflicts when that state is newer than the
    /// transaction's snapshot: at the snapshot the write was valid, and a
    /// retry sees what moved.
    async fn serializable_write_conflict(
        &self,
        id: OpenTransactionId,
        prepared: &PreparedWrite,
        error: Error,
    ) -> Error {
        let op = &prepared.op;
        if !error.is_apply_time_rejection() {
            return error;
        }
        let inner = self.inner.without_overlay();
        let Some((snapshot, own)) = self
            .inner
            .batches
            .borrow()
            .get(&id)
            .and_then(Batch::snapshot)
        else {
            return error;
        };
        let Some(row) = op.row() else {
            return error;
        };
        let moved: Result<bool, Error> = (async {
            let cut = inner.serializable_cut(snapshot, &own).await?;
            {
                Ok(inner
                    .newest_version(op.table(), row)
                    .await?
                    .is_some_and(|version| !cut.sees(version)))
            }
        })
        .await;
        match moved {
            Ok(true) => conflict("a row written by the transaction changed since its snapshot"),
            _ => error,
        }
    }

    /// Stage a write whose large values a partial update built:
    /// the batch keeps what it built for every later apply. The encryption
    /// hooks seal it first, so a refusal surfaces here, not at commit.
    async fn stage_with_edits(
        &self,
        id: OpenTransactionId,
        op: StagedOp,
        edits: LargeEdits,
    ) -> Result<(), Error> {
        self.stage_streamed(id, op, edits, None).await
    }

    /// [`Self::stage_with_edits`] of a write whose `streamed` column holds a
    /// value the encryption hooks sealed as it streamed (see
    /// [`Db::write_streamed_with_fetch`]).
    async fn stage_streamed(
        &self,
        id: OpenTransactionId,
        op: StagedOp,
        edits: LargeEdits,
        streamed: Option<large_ops::StreamedSeal<'_>>,
    ) -> Result<(), Error> {
        if cfg!(feature = "e2ee-client") {
            self.stage_sealed(id, op, edits, streamed).await
        } else {
            self.stage_chunked(id, op, edits).await
        }
    }

    /// [`Self::stage_with_edits`] of a write already sealed.
    async fn stage_chunked(
        &self,
        id: OpenTransactionId,
        op: StagedOp,
        edits: LargeEdits,
    ) -> Result<(), Error> {
        let op = self.prepare_write(op)?;
        self.stage_prepared_with_edits(id, op, edits).await
    }

    async fn stage_prepared_with_edits(
        &self,
        id: OpenTransactionId,
        mut op: PreparedWrite,
        mut edits: LargeEdits,
    ) -> Result<(), Error> {
        // A whole write over a chunked value becomes its edit of the value
        // the batch sees: its earlier writes applied, no other batch's.
        let chunked = self
            .in_overlay(id, None, async |inner, _| {
                inner.chunk_large_cells(&mut op).await
            })
            .await?;
        let prefix = {
            let inner = self.inner.as_ref();
            inner.require_mutation_admission()?;
            edits.derived.extend(chunked.derived);
            edits.pending_nodes.extend(chunked.pending_nodes);
            let mut batches = self.inner.batches.borrow_mut();
            let batch = batches
                .get_mut(&id)
                .ok_or_else(|| rejected(format!("transaction {id:?} is not open")))?;
            let prefix = batch.prefix();
            batch.edits.derived.extend(edits.derived);
            batch.edits.pending_nodes.extend(edits.pending_nodes);
            prefix
        };
        let staged = self.stage_op(id, op).await;
        if staged.is_err()
            && let Some(batch) = self.inner.batches.borrow_mut().get_mut(&id)
        {
            batch.restore_edits(prefix);
        }
        staged
    }

    /// Keep a streamed value's upload lease for as long as batch `id` is
    /// open.
    fn hold_upload(
        &self,
        id: OpenTransactionId,
        lease: crate::db::large_ops::UploadLease,
    ) -> Result<(), Error> {
        self.inner
            .batches
            .borrow_mut()
            .get_mut(&id)
            .ok_or_else(|| rejected(format!("transaction {id:?} is not open")))?
            .uploads
            .push(lease);
        Ok(())
    }

    /// The read a serializable batch `id` records (and hydrates) for one
    /// of `prepared` made through its first `prefix` staged writes, as
    /// `identity`: its windows widened over what those writes could have
    /// promoted into them (see [`Store::recorded_window`]). `None` when
    /// that is `prepared` itself, or the batch is not serializable.
    async fn widened_read(
        &self,
        id: OpenTransactionId,
        prefix: usize,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
    ) -> Result<Option<PreparedQuery>, Error> {
        if !has_window(&prepared.query) {
            return Ok(None);
        }
        // Peek without the store gate: most reads stop here.
        let staged = match self.inner.batches.borrow().get(&id) {
            Some(
                batch @ Batch {
                    kind: BatchKind::Serializable { .. },
                    ..
                },
            ) => Store::<Driver>::staged_rows(batch, prefix)?,
            _ => return Ok(None),
        };
        if staged.is_empty() {
            return Ok(None);
        }
        let inner = self.inner.without_overlay();
        inner.recorded_window(
            prepared,
            identity,
            &staged,
            inner.read_namespace(prepared).await?,
        )
    }

    async fn record_read(
        &self,
        id: OpenTransactionId,
        prepared: &PreparedQuery,
        include_deleted: bool,
        snapshot: Pos,
        through: ReadThrough,
    ) -> Result<(), Error> {
        let inner = self.inner.without_overlay();
        let Some((_, own)) = self
            .inner
            .batches
            .borrow()
            .get(&id)
            .and_then(Batch::snapshot)
        else {
            return Ok(());
        };
        // A branch read records the rows of its view: the head's, or the
        // base's it inherits, so a change to either (or a head row masking
        // a base one) conflicts.
        let read = ReadSpec {
            include_deleted,
            cut: Some(inner.serializable_cut(snapshot, &own).await?),
            in_transaction: true,
            view: through.view.clone(),
            ..ReadSpec::default()
        };
        let rows = inner.read_versions(prepared, None, &read).await?;
        if let Some(Batch {
            kind:
                BatchKind::Serializable {
                    snapshot: pinned_snapshot,
                    reads,
                    pinned,
                    ..
                },
            ..
        }) = self.inner.batches.borrow_mut().get_mut(&id)
        {
            // Only a read that succeeded pins its cut: one that failed or
            // was cancelled after its fetch leaves the next read a fresh one.
            // Even a LocalOnly read observes this cut. Later remote coverage
            // must not move a snapshot whose results have already escaped.
            // Only the head of the batch's read queue starts unpinned (a
            // ledger read starts ahead of its turn only at a pinned cut), so
            // one that found the batch unpinned is the only read that can
            // pin it, and one that found it pinned read at the pinned cut.
            if *pinned {
                debug_assert_eq!(*pinned_snapshot, snapshot, "a read moved a pinned cut");
            } else {
                *pinned_snapshot = snapshot;
                *pinned = true;
            }
            reads.push(ReadRecord {
                prepared: prepared.clone(),
                include_deleted,
                through,
                rows,
            });
        }
        Ok(())
    }
}

impl<Driver: SqlConnection + Send> TxRef<'_, Driver> {
    /// Stage one write, fetching what an asynchronous chunk store holds for
    /// it first if it needs that.
    async fn stage(&self, op: StagedOp) -> Result<(), Error> {
        self.db
            .fetching_with(&[], op, async |op| self.db.stage(self.id, op).await)
            .await
    }

    pub async fn insert(
        &self,
        table: &str,
        cells: BTreeMap<String, Value>,
        mut opts: InsertOptions,
    ) -> Result<WriteHandle, Error> {
        let row = match opts.row_id {
            Some(row) => row,
            // Drawing an id leaves the batch's overlay applied.
            None => self.db.inner.ids.borrow_mut().next_row_id(),
        };
        opts.row_id = Some(row);
        self.stage(StagedOp::Insert(table.to_owned(), cells, opts))
            .await?;
        Ok(WriteHandle {
            row,
            seq: Pos::default(),
            tx: 0,
        })
    }

    pub async fn update(
        &self,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        opts: UpdateOptions,
    ) -> Result<WriteHandle, Error> {
        self.stage(StagedOp::Update(table.to_owned(), row, cells, opts))
            .await?;
        Ok(WriteHandle {
            row,
            seq: Pos::default(),
            tx: 0,
        })
    }

    pub async fn upsert(
        &self,
        table: &str,
        row: RowUuid,
        cells: BTreeMap<String, Value>,
        opts: UpsertOptions,
    ) -> Result<WriteHandle, Error> {
        self.stage(StagedOp::Upsert(
            table.to_owned(),
            row,
            cells,
            BTreeMap::new(),
            opts,
        ))
        .await?;
        Ok(WriteHandle {
            row,
            seq: Pos::default(),
            tx: 0,
        })
    }

    pub async fn delete(
        &self,
        table: &str,
        row: RowUuid,
        opts: DeleteOptions,
    ) -> Result<WriteHandle, Error> {
        self.stage(StagedOp::Delete(table.to_owned(), row, opts))
            .await?;
        Ok(WriteHandle {
            row,
            seq: Pos::default(),
            tx: 0,
        })
    }

    /// Undelete `row`, optionally with replacement content.
    pub async fn restore(
        &self,
        table: &str,
        row: RowUuid,
        content: Option<BTreeMap<String, Value>>,
        opts: RestoreOptions,
    ) -> Result<WriteHandle, Error> {
        self.stage(StagedOp::Restore(table.to_owned(), row, content, opts))
            .await?;
        Ok(WriteHandle {
            row,
            seq: Pos::default(),
            tx: 0,
        })
    }

    pub async fn all_prepared(&self, prepared: &PreparedQuery) -> Result<Vec<CurrentRow>, Error> {
        self.all_prepared_with(prepared, false).await
    }

    /// A read in the transaction, its relations nested in their parents'
    /// cells; `include_deleted` lists deleted rows too (with their deletion
    /// metadata), as outside one.
    pub async fn all_prepared_with(
        &self,
        prepared: &PreparedQuery,
        include_deleted: bool,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.all_prepared_as(prepared, include_deleted, None).await
    }

    /// As [`Self::all_prepared_with`], seeing only what `identity`'s read
    /// policies let it see (`None`: everything).
    async fn all_prepared_as(
        &self,
        prepared: &PreparedQuery,
        include_deleted: bool,
        identity: Option<AuthorSubject>,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.all_prepared_at(prepared, include_deleted, identity, ReadTier::LocalFirst)
            .await
    }

    /// As `Self::all_prepared_as`, at `tier`: a `Remote` read waits for
    /// the authority's answer, offline too. `LocalOnly` never asks the
    /// authority; `LocalFirst` can answer offline from the replica's known cut.
    /// Reads run in first-poll order, retaining the writes staged at that poll.
    /// The first successful serializable read fixes its snapshot for later reads.
    pub async fn all_prepared_at(
        &self,
        prepared: &PreparedQuery,
        include_deleted: bool,
        identity: Option<AuthorSubject>,
        tier: ReadTier,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.all_prepared_in(
            prepared,
            include_deleted,
            identity,
            tier,
            &ReadViewSourceSpec::Current,
        )
        .await
    }

    /// As [`Self::all_prepared_at`], through `source`: a branch view (a head
    /// over an optional live or frozen base) composes as it does outside a
    /// transaction, over the transaction's staged writes.
    ///
    /// Only a mergeable transaction reads through a branch view so far: a
    /// serializable one records its read set for the root view alone, so a
    /// branch read there is refused rather than validated against the wrong
    /// rows. A historic (snapshot) source is refused in either.
    pub async fn all_prepared_in(
        &self,
        prepared: &PreparedQuery,
        include_deleted: bool,
        identity: Option<AuthorSubject>,
        tier: ReadTier,
        source: &ReadViewSourceSpec,
    ) -> Result<Vec<CurrentRow>, Error> {
        let opts = ReadOpts {
            tier,
            read_view: ReadViewSpec {
                source: source.clone(),
                include_deleted,
            },
            ..ReadOpts::default()
        };
        self.all_prepared_with_options(prepared, identity, &opts, None)
            .await
    }

    /// Binding entry point: as [`Self::all_prepared_in`], keeping the
    /// caller's whole read options (its first-load policy) and coverage
    /// check for a mergeable read's fetch, as outside a transaction. This
    /// does not select a different identity or upgrade a mergeable read's
    /// read set.
    async fn all_prepared_with_options(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        opts: &ReadOpts,
        coverage: Option<&dyn Fn() -> bool>,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.all_prepared_admitted(Ok(prepared), identity, opts, coverage, false)
            .await
            .map(|(rows, ..)| rows)
    }

    /// The rows, the snapshot they were read at (in a serializable
    /// transaction), and whether the global authority answered the read
    /// (see [`Self::read_admitted`]).
    async fn all_prepared_admitted(
        &self,
        prepared: Result<&PreparedQuery, Error>,
        identity: Option<AuthorSubject>,
        opts: &ReadOpts,
        coverage: Option<&dyn Fn() -> bool>,
        ledger: bool,
    ) -> Result<(Vec<CurrentRow>, Option<Pos>, bool), Error> {
        let source = &opts.read_view.source;
        if opts.as_of.is_some() {
            return Err(Error::new(
                ErrorCode::Query,
                "Reading as of a past time inside a transaction is not supported: a transaction \
                 reads its own snapshot",
            ));
        }
        if let ReadViewSourceSpec::Snapshot { .. } = source {
            return Err(Error::new(
                ErrorCode::Query,
                "Reading a snapshot inside a transaction is not supported yet",
            ));
        }
        // Capture staging before queueing: later writes must not leak into
        // the prefix this read admitted, even when its predecessor is cancelled.
        let (prefix, state) = {
            let batches = self.db.inner.batches.borrow();
            let batch = batches
                .get(&self.id)
                .ok_or_else(|| rejected("transaction is not open"))?;
            (batch.prefix(), batch.reads_state.clone())
        };
        let guard = TransactionRead {
            state,
            ticket: Rc::default(),
            ledger,
        };
        guard
            .state
            .borrow_mut()
            .queue
            .push_back(guard.ticket.clone());
        let reading = async {
            let outcome = match prepared {
                Ok(prepared) => {
                    self.read_admitted(prepared, identity, opts, coverage, prefix, &guard)
                        .await
                }
                Err(error) => Err(error),
            };
            // Preparation and hydration may fail before this read's turn.
            if outcome.is_err() {
                guard.wait_turn().await;
            }
            outcome
        };
        let mut reading = std::pin::pin!(reading);
        std::future::poll_fn(|cx| {
            {
                let state = guard.state.borrow();
                if state.closed {
                    return Poll::Ready(Err(rejected("transaction is no longer open")));
                }
                {
                    let mut waker = guard.ticket.waker.borrow_mut();
                    if waker
                        .as_ref()
                        .is_none_or(|prior| !prior.will_wake(cx.waker()))
                    {
                        *waker = Some(cx.waker().clone());
                    }
                }
                if !guard.is_first(&state) {
                    // The first read still owns snapshot selection. Only ledger
                    // reads can start a fetch ahead of their turn, at that cut.
                    let pinned_ledger = ledger
                        && matches!(
                            self.db.inner.batches.borrow().get(&self.id),
                            Some(Batch {
                                kind: BatchKind::Serializable { pinned: true, .. },
                                ..
                            })
                        );
                    if !pinned_ledger {
                        return Poll::Pending;
                    }
                }
            }
            reading.as_mut().poll(cx)
        })
        .await
    }

    /// The branch view `source` reads through (`None`: the root view). A
    /// live base needs nothing from the store; only a frozen one resolves
    /// its snapshot, under the store gate (which applies the staged writes
    /// of open transactions, so it is not taken for every branch read).
    async fn read_view(
        &self,
        source: &ReadViewSourceSpec,
        include_deleted: bool,
    ) -> Result<Option<View>, Error> {
        Ok(match source {
            ReadViewSourceSpec::Current | ReadViewSourceSpec::Snapshot { .. } => None,
            ReadViewSourceSpec::BranchView {
                head,
                base: None | Some(BranchViewBase::Current(_)),
            } => Some(View {
                head: head.clone(),
                base: match source {
                    ReadViewSourceSpec::BranchView {
                        base: Some(BranchViewBase::Current(base)),
                        ..
                    } => Some(base.clone()),
                    _ => None,
                },
                base_cut: None,
            }),
            ReadViewSourceSpec::BranchView { .. } => {
                let frozen = ReadOpts {
                    read_view: ReadViewSpec {
                        source: source.clone(),
                        include_deleted,
                    },
                    ..ReadOpts::for_read_tier(ReadTier::LocalOnly)
                };
                ReadSpec::of(&frozen, self.db.inner.without_overlay())
                    .await?
                    .view
            }
        })
    }

    /// The reads a serializable read of `prepared` through its first
    /// `prefix` staged writes needs besides itself, one per gather its
    /// staged rows extend: that gather seeded from the rows its staged step
    /// rows hop to and from its staged rows that match its seed filters.
    /// `listed` is what the snapshot's answer listed, if there is one.
    ///
    /// The answer, and the read recorded for the commit check, run at the
    /// snapshot without the overlay. A staged row can link the walk to an
    /// existing row that nothing led to at the snapshot (a new team under an
    /// existing one), or make an existing row a seed (renamed to match):
    /// the answer does not list what the walk reaches from there, so the
    /// replica drops it or never held it, and the recorded read does not
    /// cover it, so a concurrent change to it would go unnoticed. Hydrating
    /// and recording the gather from those rows covers them and what they
    /// reach.
    /// It costs what the staged rows touch, and may cover rows the app did
    /// not see: that can add conflicts, never miss one.
    async fn staged_continuations(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        prefix: BatchPrefix,
        snapshot: Pos,
        base: &ReadSpec,
        listed: Option<&[[u8; 16]]>,
    ) -> Result<Vec<PreparedQuery>, Error> {
        use crate::query::{Operand, Predicate};
        let query = &prepared.query;
        if query.reachable.is_empty() {
            return Ok(Vec::new());
        }
        let owner_schema = self.db.inner.owner();
        let schema = prepared.schema.as_deref().unwrap_or(&owner_schema);
        // The rows each stored table's staged writes write.
        let staged: BTreeMap<String, BTreeSet<RowUuid>> = {
            let batches = self.db.inner.batches.borrow();
            let Some(batch) = batches.get(&self.id) else {
                return Ok(Vec::new());
            };
            let mut staged: BTreeMap<String, BTreeSet<RowUuid>> = BTreeMap::new();
            for write in batch.ops.iter().take(prefix.ops) {
                if let Some(row) = write.op.row() {
                    staged
                        .entry(write.op.table().to_owned())
                        .or_default()
                        .insert(row);
                }
            }
            staged
        };
        let listed: Option<HashSet<[u8; 16]>> =
            listed.map(|listed| listed.iter().copied().collect());
        let mut continuations = Vec::new();
        for (clause, via) in query.reachable.iter().enumerate() {
            // Only a gather's seed is a set of rows of the gathered table.
            let Some(seed) = &via.seed else { continue };
            if seed.user_column.is_some() || seed.team_column != "id" {
                continue;
            }
            let in_rows = |rows: &BTreeSet<RowUuid>| {
                Predicate::In(
                    Operand::Column("id".to_owned()),
                    rows.iter()
                        .map(|row| Operand::Literal(Value::Uuid(row.0)))
                        .collect(),
                )
            };
            // Staged rows of the gathered table that match the seed filters
            // now: their reach at the snapshot is none of the answer's.
            let mut targets: Vec<[u8; 16]> = Vec::new();
            if let Some(rows) = staged.get(schema.stored_table(&seed.table)?) {
                let mut seeds = Query::from(seed.table.as_str()).filter(in_rows(rows));
                seeds.filters.extend(seed.filters.iter().cloned());
                let seeds = prepared.derived(seeds, "staged seeds");
                let seeds = self
                    .overlay_rows(&seeds, identity, prefix, snapshot, base)
                    .await?;
                targets.extend(seeds.iter().map(|row| *row.id.0.as_bytes()));
            }
            // Where the staged step rows hop to, as the overlay has them.
            let steps = match staged.get(schema.stored_table(&via.edge_table)?) {
                Some(rows) => {
                    let steps = prepared.derived(
                        Query::from(via.edge_table.as_str()).filter(in_rows(rows)),
                        "staged steps",
                    );
                    self.overlay_rows(&steps, identity, prefix, snapshot, base)
                        .await?
                }
                None => Vec::new(),
            };
            let hop = via.edge_parent_column.as_str();
            targets.extend(steps.iter().filter_map(|step| {
                // A step that hops to its own row (a descendants
                // gather) names it by id, which is not a cell.
                if hop == "id" {
                    return Some(*step.id.0.as_bytes());
                }
                step.cells().find_map(|(name, value)| match (name, value) {
                    (name, Some(Value::Uuid(target))) if name == hop => Some(*target.as_bytes()),
                    (name, Some(Value::Nullable(Some(target)))) if name == hop => {
                        match target.as_ref() {
                            Value::Uuid(target) => Some(*target.as_bytes()),
                            _ => None,
                        }
                    }
                    _ => None,
                })
            }));
            // A target the answer listed is covered by the read itself.
            targets.retain(|target| {
                listed
                    .as_ref()
                    .is_none_or(|listed| !listed.contains(target))
            });
            targets.sort_unstable();
            targets.dedup();
            if !targets.is_empty() {
                continuations.push(prepared.reseeded(clause, &targets));
            }
        }
        Ok(continuations)
    }

    /// The rows of `prepared` through the first `prefix` staged writes, at
    /// the snapshot.
    async fn overlay_rows(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        prefix: BatchPrefix,
        snapshot: Pos,
        base: &ReadSpec,
    ) -> Result<Vec<CurrentRow>, Error> {
        self.db
            .in_overlay_prefix(self.id, prefix, async |inner, cut| {
                let read = ReadSpec {
                    cut: cut.map(|cut| Cut {
                        seq: snapshot,
                        ..cut
                    }),
                    ..base.clone()
                };
                inner.run_for_reader(prepared, identity, &read, true).await
            })
            .await
    }

    /// Only widen a plain page of stored rows. One staged row can move one
    /// other row across each edge. Related rows can change many results, and
    /// fetching another parent can bring all its children along with it.
    fn mergeable_fetch(
        &self,
        prepared: &PreparedQuery,
        prefix: usize,
        identity: Option<AuthorSubject>,
        source: &ReadViewSourceSpec,
    ) -> Result<Option<PreparedQuery>, Error> {
        let query = &prepared.query;
        let Some(limit) = query.limit else {
            return Ok(None);
        };
        if limit == 0
            || prefix == 0
            || !query.array_subqueries.is_empty()
            || !query.includes.is_empty()
            || !row_local(query)
            || !matches!(source, ReadViewSourceSpec::Current)
            || prepared.schema.is_some()
            || crate::schema::history::is_history_table(&query.table)
        {
            return Ok(None);
        }
        let inner = &self.db.inner;
        let schema = inner.published_schema.borrow();
        let Some(table) = schema.tables.get(&query.table) else {
            return Ok(None);
        };
        // Staged rows are counted by UUID, which branch copies can share.
        if !table.branch_by.is_empty() {
            return Ok(None);
        }
        let batches = inner.batches.borrow();
        let Some(batch) = batches.get(&self.id) else {
            return Ok(None);
        };
        let staged = Store::<Driver>::staged_rows(batch, prefix)?;
        let Some(&n) = staged.get(&table.stored) else {
            return Ok(None);
        };
        // sync::remote_query sends the prefix through offset + limit. Its
        // widened end is also an upper bound on the widened limit itself.
        if limit
            .checked_add(query.offset)
            .and_then(|end| end.checked_add(n))
            .is_none()
        {
            return Ok(None);
        }
        // Only the policy can read other tables here. Inspect it alone so
        // the query's filters and ordering keep their actual read options.
        let policies = schema.policy_schema();
        if policies
            .by_stored(&table.stored)
            .and_then(|t| t.policy(Operation::Select))
            .is_some_and(|policy| !row_local_policy(policy))
        {
            let author = identity.unwrap_or(inner.identity.author);
            let reads = inner.policy_reads(policies, &table.stored, author)?;
            if reads.iter().any(|name| staged.contains_key(name)) {
                return Ok(None);
            }
        }
        // Fetching an extra row also brings the rows its read policy needs.
        let mut widened = query.clone();
        widen(&mut widened.limit, &mut widened.offset, n);
        Ok(Some(prepared.with_query(widened, "widened")))
    }

    /// Also says whether the global authority answered the read: every
    /// fetch it made upstream was answered, and answered globally
    /// (`Db::fetch`). A read that fell back to the replica, or asked
    /// nothing upstream, was not.
    async fn read_admitted(
        &self,
        prepared: &PreparedQuery,
        identity: Option<AuthorSubject>,
        opts: &ReadOpts,
        coverage: Option<&dyn Fn() -> bool>,
        prefix: BatchPrefix,
        admission: &TransactionRead,
    ) -> Result<(Vec<CurrentRow>, Option<Pos>, bool), Error> {
        let tier = opts.tier;
        let include_deleted = opts.read_view.include_deleted;
        let source = &opts.read_view.source;
        // Except for LocalOnly, a client hydrates a serializable read from
        // the authority at the snapshot first. LocalFirst may answer from
        // the replica when the link cannot answer.
        let (snapshot, supplied) = match self.db.inner.batches.borrow().get(&self.id) {
            Some(Batch {
                kind:
                    BatchKind::Serializable {
                        snapshot,
                        pinned,
                        supplied,
                        ..
                    },
                ..
            }) => (Some((*snapshot, *pinned)), *supplied),
            _ => (None, false),
        };
        if let (Some(_), Some(flat_join)) = (snapshot, &prepared.query.flat_join) {
            // Its read set would need each occurrence's joined rows.
            let joined = flat_join
                .sources
                .iter()
                .map(|source| format!("`{}`", source.table))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Error::new(
                ErrorCode::Query,
                format!(
                    "Reading a flat join of `{}` with {joined} is not supported in serializable \
                     transactions yet",
                    prepared.query.table
                ),
            ));
        }
        if snapshot.is_some() && include_deleted && !prepared.query.array_subqueries.is_empty() {
            // Its read set would need each deleted row's related rows.
            let related = prepared
                .query
                .array_subqueries
                .iter()
                .map(|relation| format!("`{}`", relation.table))
                .collect::<Vec<_>>()
                .join(", ");
            return Err(Error::new(
                ErrorCode::Query,
                format!(
                    "Reading deleted `{}` rows together with {related} is not supported in \
                     serializable transactions yet",
                    prepared.query.table
                ),
            ));
        }
        // A serializable read resolves its view before fetching, so a
        // frozen base it cannot resolve fails before asking the authority.
        let mut view = match snapshot {
            Some(_) => Some(self.read_view(source, include_deleted).await?),
            None => None,
        };
        // A caller-supplied position predates admission. Apply the same
        // completeness check as a replica hydrating a serializable read.
        if supplied && let (Some((at, _)), Some(author)) = (snapshot, identity) {
            let inner = self.db.inner.without_overlay();
            let owner = inner.owner();
            let namespace = inner
                .identity_namespace(prepared.source_schema(&owner))
                .await?;
            let read = ReadSpec {
                include_deleted,
                view: view.clone().flatten(),
                cut: Some(Cut::at(at)),
                ..ReadSpec::default()
            };
            inner
                .require_complete(prepared, author, &read, None, namespace)
                .await?;
        }
        // What this store had removed when the answer arrived.
        let mut mark = None;
        let mut answer = if let Some((snapshot, pinned)) = snapshot
            && self.db.is_client()
            && tier != ReadTier::LocalOnly
        {
            // A ledger read that pins the snapshot lists every row at one
            // accepted cut, the transaction's own writes included. Own
            // commits accepted past the position this replica knows (above
            // a cross-shard hold) have no such cut yet: wait for them to
            // settle, so the answer pins a cut that covers them. A snapshot
            // already pinned below them refuses below instead, as does a
            // commit still pending when the transaction began.
            if !pinned && admission.ledger {
                let own = self
                    .db
                    .inner
                    .batches
                    .borrow()
                    .get(&self.id)
                    .and_then(Batch::snapshot)
                    .map(|(_, own)| own);
                if let Some(own) = own {
                    self.db.settle_own_accepted(&own).await;
                }
            }
            let at = pinned.then_some((snapshot, PinnedRead::Complete));
            // Hydrate what the read will record, not just what it returns:
            // a widened window's extra rows are what the overlay promotes.
            let widened = self
                .db
                .widened_read(self.id, prefix.ops, prepared, identity)
                .await?;
            let hydrated = widened.as_ref().unwrap_or(prepared);
            self.db.remote_shape(&hydrated.query)?;
            self.db
                .fetch_marked(
                    hydrated,
                    at,
                    include_deleted,
                    if tier == ReadTier::Remote {
                        sync::RemoteReach::REMOTE
                    } else {
                        sync::RemoteReach::BEST_EFFORT
                    },
                    None,
                    None,
                    tier == ReadTier::Remote,
                    source,
                )
                .await?
                .map(|(answer, answered)| {
                    mark = Some(answered);
                    answer
                })
        } else {
            None
        };
        // Only the admitted head can take the cut, read its staged
        // prefix, and record the result.
        admission.wait_turn().await;
        let snapshot = snapshot.map(|(snapshot, pinned)| {
            if pinned {
                snapshot
            } else {
                answer.as_ref().map_or(snapshot, |(at, ..)| *at)
            }
        });
        let non_durable = self.db.inner.non_durable.get();
        if snapshot.is_none()
            && self.db.is_client()
            && let Some(reach) = sync::remote_reach(opts, non_durable, false)
            && let Some(deadline) = sync::remote_deadline(opts, non_durable, true)
        {
            // A mergeable read fetches as a read outside a transaction does.
            // A cold non-durable foreground asks its durable relay (its
            // worker) at its own tier and first-load wait, including while
            // that relay's server is offline; a durable client asks the
            // server on Remote, or on LocalFirst with `WaitForRemote`. A
            // Remote read waits for the server while offline (`strict`).
            //
            // Records nothing: the read keeps its admitted prefix and its
            // no-read-set semantics below. Unlike a read outside a
            // transaction, it neither pins the fetched position
            // (`Position::At`) nor filters a Remote read to settled rows: it
            // has no snapshot, so it reads the overlay's current cut (at
            // least as new as that answer), with other writers' unsettled
            // rows visible, as a serializable read's overlay shows them.
            // As outside a transaction, the query must have a synced shape.
            let widened = self.mergeable_fetch(prepared, prefix.ops, identity, source)?;
            let hydrated = widened.as_ref().unwrap_or(prepared);
            self.db.remote_shape(&hydrated.query)?;
            answer = self
                .db
                .fetch_marked(
                    hydrated,
                    None,
                    include_deleted,
                    reach,
                    deadline,
                    coverage,
                    tier == ReadTier::Remote,
                    source,
                )
                .await?
                .map(|(answer, answered)| {
                    mark = Some(answered);
                    answer
                });
        }
        let mut authority = answer.as_ref().is_some_and(|(.., global)| *global);
        // A frozen base resolves its snapshot only now: a cold foreground
        // learns the state it was captured at from the fetch above.
        let view = match view.take() {
            Some(view) => view,
            None => self.read_view(source, include_deleted).await?,
        };
        let through = ReadThrough {
            view,
            source: source.clone(),
        };
        // Gathers its staged rows extend past the answer: hydrated at the
        // answer's position, so the walk below finds and keeps the rows
        // they reach, and recorded with the read ([`Self::staged_continuations`]).
        let continuations = match snapshot {
            Some(snapshot) => {
                let base = ReadSpec {
                    include_deleted,
                    view: through.view.clone(),
                    local_only: tier == ReadTier::LocalOnly,
                    ..ReadSpec::default()
                };
                self.staged_continuations(
                    prepared,
                    identity,
                    prefix,
                    snapshot,
                    &base,
                    answer.as_ref().map(|(_, listed, _)| listed.as_slice()),
                )
                .await?
            }
            None => Vec::new(),
        };
        if let Some((at, listed, _)) = &mut answer {
            for continuation in &continuations {
                self.db.remote_shape(&continuation.query)?;
                let more = self
                    .db
                    .fetch(
                        continuation,
                        Some((*at, PinnedRead::Complete)),
                        include_deleted,
                        if tier == ReadTier::Remote {
                            sync::RemoteReach::REMOTE
                        } else {
                            sync::RemoteReach::BEST_EFFORT
                        },
                        None,
                        None,
                        tier == ReadTier::Remote,
                        source,
                    )
                    .await?;
                match more {
                    Some((_, more, global)) => {
                        listed.extend(more);
                        authority &= global;
                    }
                    // Its rows are the replica's.
                    None => authority = false,
                }
            }
        }
        // Relations nest inside the overlay, so they see staged rows too.
        // Offloaded leaves are fetched as for any read.
        let (mut rows, prepared) = self
            .db
            .fetching_with(&[], (), async |()| {
                // Both remote hydration and offloaded chunks may yield while
                // owner policies change. Resolve policy at each evaluation.
                let prepared = match identity {
                    Some(_) => self.db.execution_query(prepared),
                    None => std::borrow::Cow::Borrowed(prepared),
                };
                let rows = self
                    .db
                    .in_overlay_prefix(self.id, prefix, async |inner, cut| {
                        // Keep the overlay's own writes at the fetched cut.
                        let cut = cut.map(|cut| Cut {
                            seq: snapshot.unwrap_or(cut.seq),
                            ..cut
                        });
                        let read = ReadSpec {
                            include_deleted,
                            cut,
                            in_transaction: snapshot.is_some(),
                            view: through.view.clone(),
                            // A `LocalOnly` read asks for nothing, not even
                            // missing merge inputs (E2EE §4.6).
                            local_only: tier == ReadTier::LocalOnly,
                            ..ReadSpec::default()
                        };
                        // Judged by its answer's listing, it reads
                        // without its window (`listed_only`).
                        let run = match &answer {
                            Some(_) => sync::listed_read(&prepared),
                            None => std::borrow::Cow::Borrowed(&*prepared),
                        };
                        let roots = inner.run_for_reader(&run, identity, &read, true).await?;
                        inner
                            .nest_relations(&prepared, identity, &read, roots)
                            .await
                    })
                    .await?;
                Ok((rows, prepared))
            })
            .await?;
        // Only the rows the answer lists are the server's result
        // (INV-SYNC-48), for a read that admits them by other rows.
        if let Some((at, listed, _)) = &answer {
            sync::listed_only(&prepared.query, &mut rows, at.seq, listed);
        }
        // Read from this store, the rows are the answer's result only while
        // the store has removed nothing the read depends on since the answer
        // arrived (an eviction, a row hidden, versions dropped below a
        // history floor), other than by the answer's own listing: a row it
        // lists may be gone. A read at the answer's position (any
        // serializable read) reads accepted versions as of it, which later
        // ones leave as they were; one without a snapshot reads the store as
        // it is now, which a version past the answer may have changed.
        if authority && let (Some(mark), Some((at, ..))) = (mark, &answer) {
            let inner = self.db.inner.without_overlay();
            let spec = ReadSpec {
                include_deleted,
                view: through.view.clone(),
                ..ReadSpec::default()
            };
            let tables = inner
                .answer_dependencies(&prepared, identity, &spec)
                .await?;
            if inner.removed_since(&tables, mark)
                || (snapshot.is_none() && inner.newer_than(&tables, at.seq).await?)
            {
                authority = false;
            }
        }
        if let Some(snapshot) = snapshot {
            if admission.ledger
                && rows.iter().any(|row| {
                    let at = row.seq();
                    !at.accepted() || at.seq > snapshot.seq
                })
            {
                return Err(Error::new(
                    ErrorCode::NotObserved,
                    format!(
                        "a ledger read of `{}` found a row not accepted at its cut",
                        prepared.query.table
                    ),
                ));
            }
            let widened = self
                .db
                .widened_read(self.id, prefix.ops, &prepared, identity)
                .await?;
            for continuation in &continuations {
                self.db
                    .record_read(
                        self.id,
                        continuation,
                        include_deleted,
                        snapshot,
                        through.clone(),
                    )
                    .await?;
            }
            self.db
                .record_read(
                    self.id,
                    widened.as_ref().unwrap_or(&prepared),
                    include_deleted,
                    snapshot,
                    through,
                )
                .await?;
        }
        Ok((rows, snapshot, authority))
    }

    /// A point read is a one-row query, so it validates like any other read.
    pub async fn read(
        &self,
        table: &str,
        row: RowUuid,
    ) -> Result<Option<BTreeMap<String, Value>>, Error> {
        let query = Query::from(table).filter(crate::query::eq(
            crate::query::col("id"),
            crate::query::lit(Value::Uuid(row.0)),
        ));
        let prepared = self.db.prepare_query(&query)?;
        let rows = self.all_prepared(&prepared).await?;
        Ok(rows.into_iter().next().map(|row| {
            row.cells
                .iter()
                .filter_map(|(name, value)| Some((name.clone(), value.clone()?)))
                .collect()
        }))
    }
}

/// The admitted versions [`Db::governed_view`] serves, as the store had
/// them when it last published its schema. A version is compiled on first
/// use and kept until the next publish, so every session on it shares one.
/// It may be asked for while an operation is suspended partway through a
/// schema change, so it is compiled from what was published, never from
/// the store's own names, versions and schema, which that change replaces.
struct PublishedVersions {
    names: Rc<crate::names::Names>,
    admitted: Rc<Vec<(crate::ids::SchemaVersionId, JazzSchema)>>,
    owner: Rc<Schema>,
    owner_version: crate::ids::SchemaVersionId,
    built: HashMap<crate::ids::SchemaVersionId, Rc<Schema>>,
}

impl PublishedVersions {
    fn get(&mut self, version: crate::ids::SchemaVersionId) -> Option<Rc<Schema>> {
        if let Some(built) = self.built.get(&version) {
            return Some(built.clone());
        }
        let jazz = if version == self.owner_version {
            &self.owner.jazz
        } else {
            &self.admitted.iter().find(|(id, _)| *id == version)?.1
        };
        let named = match self.names.get(&version) {
            Some(names) => Schema::stored_as(jazz, names, self.names.tags()),
            None => Schema::new(jazz, self.names.tags()),
        };
        let built = Rc::new(named.with_policies_of(self.owner.clone()));
        self.built.insert(version, built.clone());
        Some(built)
    }
}

#[cfg(test)]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// Every admitted version compiled at once from the store's own state,
    /// as an oracle for [`Self::governed_view`]. Only between operations is
    /// that state what was last published.
    pub(crate) fn compiled_at_once(&self) -> Vec<(crate::ids::SchemaVersionId, Rc<Schema>)> {
        let store = self.inner.without_overlay();
        let owner = store.owner();
        let compile = |schema: &JazzSchema| {
            let governed = store.named(schema).with_policies_of(owner.clone());
            (schema.version_id(), Rc::new(governed))
        };
        let earlier = store.admitted();
        let earlier = earlier
            .iter()
            .filter(|(id, _)| *id != store.owner_version.get());
        std::iter::once(compile(&owner.jazz))
            .chain(earlier.map(|(_, schema)| compile(schema)))
            .collect()
    }

    /// The compiled schema [`Self::governed_view`] serves `version` by.
    pub(crate) fn governed_schema(
        &self,
        version: crate::ids::SchemaVersionId,
    ) -> Option<Rc<Schema>> {
        self.governed_view(version)?.view
    }

    /// Drop the versions compiled so far, so the next use compiles again.
    pub(crate) fn forget_compiled(&self) -> usize {
        let mut published = self.inner.published_versions.borrow_mut();
        std::mem::take(&mut published.as_mut().unwrap().built).len()
    }
}

/// See [`Store::admitted_types`].
#[derive(Default)]
struct AdmittedTypes {
    versions: Vec<crate::ids::SchemaVersionId>,
    types: Rc<HashMap<(String, String), ValueType>>,
}

/// An owned serializable transaction (`Db::serializable_tx`). Reads and writes
/// go through the `TxRef` it derefs to; dropping it uncommitted abandons it.
pub struct SerializableTx<
    'a,
    #[cfg(feature = "sqlite")] Driver: SqlConnection + Send = DefaultConnection,
    #[cfg(not(feature = "sqlite"))] Driver: SqlConnection + Send,
> {
    tx: TxRef<'a, Driver>,
    committed: bool,
}

impl<'a, Driver: SqlConnection + Send> std::ops::Deref for SerializableTx<'a, Driver> {
    type Target = TxRef<'a, Driver>;

    fn deref(&self) -> &TxRef<'a, Driver> {
        &self.tx
    }
}

impl<Driver: SqlConnection + Send> SerializableTx<'_, Driver> {
    pub async fn commit(mut self) -> Result<TxReceipt, Error> {
        let receipt = self.tx.db.commit_serializable_handle(self.tx.id).await;
        // A failed commit has already taken the batch, so there is nothing
        // left to abandon either way.
        self.committed = true;
        receipt
    }
}

impl<Driver: SqlConnection + Send> Drop for SerializableTx<'_, Driver> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = self.tx.db.abandon_transaction_handle(self.tx.id);
        }
    }
}

impl<Driver: SqlConnection + Send> Db<Driver> {
    pub async fn serializable_tx(&self) -> Result<SerializableTx<'_, Driver>, Error> {
        let id = OpenTransactionId::new();
        self.begin_serializable(id).await?;
        Ok(SerializableTx {
            tx: self.tx_ref(id),
            committed: false,
        })
    }
}

/// The versions, each with the lenses into it, a store passes through to
/// reach `target` along `migrations`: starting at a version it `admitted`
/// (else at a version no lens leads to), ending at `target`. Empty when the
/// store admitted `target` or no such path exists.
/// Why a store shipping the app's `migrations` may not take `schema`: it
/// has not admitted it, and they do not lead to it, so it would name it
/// otherwise than the server does (SPEC 10.7). None for a store shipping
/// none (an authority, a tool reading any version) and for the empty schema.
fn outside_migrations(
    migrations: &Migrations,
    schema: &JazzSchema,
    admitted: impl Fn(&crate::ids::SchemaVersionId) -> bool,
) -> Option<Error> {
    let version = schema.version_id();
    let shipped = migrations.schemas.iter().any(|s| s.version_id() == version)
        || migrations.lenses.iter().any(|lens| lens.target == version);
    if migrations.schemas.is_empty()
        || shipped
        || schema.runtime().tables.is_empty()
        || admitted(&version)
    {
        return None;
    }
    Some(schema_error(format!(
        "schema version {} is not among the app's migrations: regenerate them \
         (`jazz-tools validate`) and pass them to the client",
        uuid::Uuid::from_bytes(*version.as_bytes())
    )))
}

#[cfg(feature = "sqlite")]
thread_local! {
    /// Whether a scratch store admitting an app's whole history is opening.
    static IN_SCRATCH: Cell<bool> = const { Cell::new(false) };
}

/// An in-memory store that admitted the app's whole history.
#[cfg(feature = "sqlite")]
async fn scratch(schema: &JazzSchema, migrations: &Migrations) -> Result<Db, Error> {
    let identity = crate::options::DbIdentity {
        node: crate::ids::NodeUuid::from_bytes([0; 16]),
        author: crate::ids::AuthorSubject::system_at(crate::ids::NodeUuid::from_bytes([0; 16])),
    };
    let mut config = DbConfig::new(schema.clone(), identity);
    config.migrations = migrations.clone();
    let was = IN_SCRATCH.with(|scratch| scratch.replace(true));
    let conn = Storage::open_in_memory().map_err(storage);
    let db = match conn {
        Ok(conn) => Box::pin(Db::open_storage(config, conn)).await,
        Err(error) => Err(error),
    };
    IN_SCRATCH.with(|scratch| scratch.set(was));
    db
}

/// What a store that admitted `migrations` keeps for `schema` (see
/// [`crate::current`]), for [`DbConfig::with_current_version`].
#[cfg(feature = "sqlite")]
pub async fn current_version(
    schema: &JazzSchema,
    migrations: &Migrations,
) -> Result<crate::current::CurrentVersion, Error> {
    let db = scratch(schema, migrations).await?;
    let inner = db.inner.without_overlay();
    Ok(crate::current::CurrentVersion::of(
        &inner.owner(),
        &inner.names(),
        &inner.physical(),
        &inner.retention(),
    ))
}

#[cfg(feature = "sqlite")]
/// Every version of the app's history to `schema`, in admission order,
/// with where each stores its tables and columns.
async fn history(
    schema: &JazzSchema,
    migrations: &Migrations,
) -> Result<
    Vec<(
        crate::ids::SchemaVersionId,
        JazzSchema,
        crate::values::StoredNames,
    )>,
    Error,
> {
    let db = scratch(schema, migrations).await?;
    let inner = db.inner.without_overlay();
    let admitted = inner.admitted();
    Ok(inner
        .names()
        .in_order()
        .into_iter()
        .filter_map(|(version, names)| {
            let (_, jazz) = admitted.iter().find(|(id, _)| *id == version)?;
            Some((version, jazz.clone(), names.clone()))
        })
        .collect())
}

/// The versions to admit, each with the lens it is admitted along, to
/// reach `target` along the app's migrations: every store takes the same
/// path, so each derives the names its authority did (SPEC 10.7).
///
/// Of several lenses into a version, every source is admitted first and
/// the version is named by the lens from the smallest one, as the
/// authority's `Names::resolve` picks it. A version no lens leads into but
/// compatible with one some lens does (the same tables and columns, see
/// `compatibility_id`) is reached from that one by an empty lens, as
/// deployment connects them.
fn migration_path(
    migrations: &Migrations,
    target: &JazzSchema,
    admitted: impl Fn(&crate::ids::SchemaVersionId) -> bool,
) -> Vec<(JazzSchema, Vec<MigrationLens>)> {
    use crate::ids::SchemaVersionId;
    /// The app's migrations by version, built once per walk: the walk
    /// visits each version and looks up its source, lenses and compatible
    /// versions, which scanning the lists for would make quadratic.
    struct Index<'a> {
        /// The first shipped schema of each version.
        schemas: BTreeMap<SchemaVersionId, &'a JazzSchema>,
        /// The lenses into each version, by ascending source.
        into: BTreeMap<SchemaVersionId, Vec<&'a MigrationLens>>,
        /// The shipped schemas of each compatibility id, in shipped order,
        /// built when a version no lens leads into first needs them.
        compatible: std::cell::OnceCell<BTreeMap<SchemaVersionId, Vec<&'a JazzSchema>>>,
        shipped: &'a [JazzSchema],
    }
    impl<'a> Index<'a> {
        fn compatible(&self, id: SchemaVersionId) -> &[&'a JazzSchema] {
            self.compatible
                .get_or_init(|| {
                    let mut compatible: BTreeMap<_, Vec<_>> = BTreeMap::new();
                    for schema in self.shipped {
                        compatible
                            .entry(schema.compatibility_id())
                            .or_default()
                            .push(schema);
                    }
                    compatible
                })
                .get(&id)
                .map_or(&[], Vec::as_slice)
        }
    }
    fn walk(
        index: &Index<'_>,
        schema: &JazzSchema,
        admitted: &dyn Fn(&SchemaVersionId) -> bool,
        visiting: &mut BTreeSet<SchemaVersionId>,
    ) -> Option<Vec<(JazzSchema, Vec<MigrationLens>)>> {
        let version = schema.version_id();
        if admitted(&version) {
            return Some(vec![(schema.clone(), Vec::new())]);
        }
        if !visiting.insert(version) {
            return None;
        }
        let path = step(index, schema, admitted, visiting);
        visiting.remove(&version);
        path
    }
    fn step(
        index: &Index<'_>,
        schema: &JazzSchema,
        admitted: &dyn Fn(&SchemaVersionId) -> bool,
        visiting: &mut BTreeSet<SchemaVersionId>,
    ) -> Option<Vec<(JazzSchema, Vec<MigrationLens>)>> {
        let version = schema.version_id();
        let into = index.into.get(&version).map_or(&[][..], Vec::as_slice);
        if !into.is_empty() {
            // Every lens's source is admitted first, as on the authority,
            // so this version is named by the lens from the smallest one
            // and refused where the lenses disagree (`Names::resolve`). A
            // lens from a version the app's migrations lack leaves no
            // path: without it this version could be named otherwise.
            let mut path: Vec<(JazzSchema, Vec<MigrationLens>)> = Vec::new();
            let mut on_path = BTreeSet::new();
            for lens in into {
                let source = index.schemas.get(&lens.source)?;
                for step in walk(index, source, admitted, visiting)? {
                    if on_path.insert(step.0.version_id()) {
                        path.push(step);
                    }
                }
            }
            path.push((
                schema.clone(),
                into.iter().map(|lens| (*lens).clone()).collect(),
            ));
            return Some(path);
        }
        // No lens leads here: from the smallest compatible version one
        // leads into (or this store admitted), by an empty lens.
        let mut anchors: Vec<&JazzSchema> = index
            .compatible(schema.compatibility_id())
            .iter()
            .copied()
            .filter(|s| s.version_id() != version)
            .filter(|s| {
                let id = s.version_id();
                admitted(&id) || index.into.contains_key(&id)
            })
            .collect();
        anchors.sort_by_key(|s| s.version_id());
        for anchor in anchors {
            let Ok(empty) = MigrationLens::new(anchor.version_id(), version, Vec::new()) else {
                continue;
            };
            if let Some(mut path) = walk(index, anchor, admitted, visiting) {
                path.push((schema.clone(), vec![empty]));
                return Some(path);
            }
        }
        // A first version: admitted without a lens.
        Some(vec![(schema.clone(), Vec::new())])
    }
    if admitted(&target.version_id()) {
        return Vec::new();
    }
    let mut index = Index {
        schemas: BTreeMap::new(),
        into: BTreeMap::new(),
        compatible: std::cell::OnceCell::new(),
        shipped: &migrations.schemas,
    };
    for schema in &migrations.schemas {
        index.schemas.entry(schema.version_id()).or_insert(schema);
    }
    for lens in &migrations.lenses {
        // An index-only change has a step of its own, from a version to
        // itself: single-column indexes are outside the version id. It leads
        // nowhere new, and deployment skips it too.
        if lens.source != lens.target {
            index.into.entry(lens.target).or_default().push(lens);
        }
    }
    for lenses in index.into.values_mut() {
        lenses.sort_by_key(|lens| lens.source);
    }
    let mut visiting = BTreeSet::new();
    match walk(&index, target, &admitted, &mut visiting) {
        Some(path) if path.len() > 1 || !path[0].1.is_empty() => path,
        _ => Vec::new(),
    }
}

/// The statement checking a policy `condition` (with `params` leading
/// parameters) on one row of `table` at one branch key: the row and the
/// key are the next two parameters.
fn policy_check_sql(table: &Table, condition: &str, params: usize) -> String {
    format!(
        "SELECT COALESCE({condition}, 0) FROM {} AS a WHERE a.id = ?{} AND a._branch = ?{}",
        quote(&table.stored),
        params + 1,
        params + 2
    )
}

/// A policy check's statement for one [`CheckKey`], under the claims and
/// the enum-tag epoch it was compiled with.
struct CheckPlan {
    claims: Option<BTreeMap<String, Value>>,
    epoch: u64,
    sql: String,
    /// The parameters before the row and branch ones.
    params: Vec<Sql>,
    /// The policy compiled to `1`: any existing row passes.
    constant: bool,
}

/// What a kept policy check was compiled for. The version, bundle, naming
/// and governing schema keep schemas of different versions apart; they do
/// not tell two policy sets of one version apart (a permissions-only
/// change keeps the version, and the new schema may take the old one's
/// address). That is why a schema change clears every kept check
/// ([`Store::clear_check_plans`] from `reset_everything`).
#[derive(Clone, PartialEq, Eq, Hash)]
struct CheckKey {
    namespace: Option<[u8; 16]>,
    schema: usize,
    version: crate::ids::SchemaVersionId,
    bundle: Option<crate::catalogue::BundleId>,
    stored_names: bool,
    governing: Option<(
        usize,
        crate::ids::SchemaVersionId,
        Option<crate::catalogue::BundleId>,
    )>,
    table: String,
    operation: Operation,
    author: AuthorSubject,
}

impl CheckKey {
    fn new(
        schema: &Schema,
        table: &Table,
        operation: Operation,
        author: AuthorSubject,
        namespace: Option<[u8; 16]>,
    ) -> Self {
        Self {
            namespace,
            schema: std::ptr::from_ref(schema) as usize,
            version: schema.version,
            bundle: schema.bundle,
            stored_names: schema.stored_names,
            governing: schema.policies_from.as_ref().map(|governing| {
                (
                    Rc::as_ptr(governing) as usize,
                    governing.version,
                    governing.bundle,
                )
            }),
            table: table.stored.clone(),
            operation,
            author,
        }
    }
}

/// The kept policy checks of a store. A key keeps a plan for each of the
/// last [`CheckPlans::PER_KEY`] claims it was checked under, so an author
/// whose claims alternate (a session served with request claims beside its
/// own) does not compile on every switch. At [`CheckPlans::cap`] keys the
/// store forgets them all and starts again: authors come and go, and the
/// map must not grow with every one a long-lived server has seen. A store
/// whose live keys (authors × tables × operations × schemas) exceed the
/// cap therefore compiles about as often as with no kept checks at all.
struct CheckPlans {
    plans: HashMap<CheckKey, Vec<Rc<CheckPlan>>>,
    cap: usize,
    /// Tests: key every schema as if it took the address of the last one
    /// dropped, which an allocator may or may not do.
    #[cfg(any(test, feature = "testing"))]
    reused_addresses: bool,
}

impl Default for CheckPlans {
    fn default() -> Self {
        Self {
            plans: HashMap::new(),
            cap: Self::CAP,
            #[cfg(any(test, feature = "testing"))]
            reused_addresses: false,
        }
    }
}

impl CheckPlans {
    /// Each kept key costs about 1.8 KB of resident memory with one claims
    /// set (its key, the statement's text and parameters, the claims it
    /// was compiled under, and the map entry), measured as the RSS growth
    /// of 8 000 authors each kept once under a membership `EXISTS` read
    /// policy; a key holding [`CheckPlans::PER_KEY`] claims sets costs up
    /// to about twice that. At 16 384 keys the worst case was about 30 MB
    /// per store, up to 60 MB with two claims sets per key. At 4 096 it is
    /// about 7 MB, up to 15 MB, while still holding every author of a
    /// deployment of a few hundred authors × tables × operations.
    const CAP: usize = 4_096;
    const PER_KEY: usize = 2;

    fn key(
        &self,
        schema: &Schema,
        table: &Table,
        operation: Operation,
        author: AuthorSubject,
        namespace: Option<[u8; 16]>,
    ) -> CheckKey {
        #[allow(unused_mut)]
        let mut key = CheckKey::new(schema, table, operation, author, namespace);
        #[cfg(any(test, feature = "testing"))]
        if self.reused_addresses {
            key.schema = 0;
            if let Some((address, ..)) = &mut key.governing {
                *address = 0;
            }
        }
        key
    }

    fn get(
        &self,
        key: &CheckKey,
        claims: Option<&BTreeMap<String, Value>>,
        epoch: u64,
    ) -> Option<Rc<CheckPlan>> {
        self.plans
            .get(key)?
            .iter()
            .find(|plan| plan.epoch == epoch && plan.claims.as_ref() == claims)
            .cloned()
    }

    fn put(&mut self, key: CheckKey, plan: Rc<CheckPlan>) {
        if self.plans.len() >= self.cap && !self.plans.contains_key(&key) {
            self.plans.clear();
        }
        let kept = self.plans.entry(key).or_default();
        kept.retain(|old| old.epoch == plan.epoch && old.claims != plan.claims);
        kept.insert(0, plan);
        kept.truncate(Self::PER_KEY);
    }

    fn clear(&mut self) {
        self.plans.clear();
    }
}

#[cfg(any(test, feature = "testing"))]
impl<Driver: SqlConnection + Send> Db<Driver> {
    /// For each branch key `row` of `table` is stored at: `author`'s
    /// `operation` check as a store runs it (kept plans; `existing`: as for
    /// a row just read), and compiled afresh.
    pub async fn policy_check_for_test(
        &self,
        table: &str,
        row: RowUuid,
        author: AuthorSubject,
        operation: Operation,
        existing: bool,
    ) -> Result<Vec<(bool, bool)>, Error> {
        let _operation = self.write_operation().await;
        let schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let table = schema.table(table)?;
        let keys: Vec<Vec<u8>> = {
            let mut statement = inner
                .conn
                .prepare(
                    &format!("SELECT _branch FROM {} WHERE id = ?1", quote(&table.stored)),
                    false,
                )
                .map_err(storage)?;
            let rows = statement
                .query_map([row.0.as_bytes().as_slice()], |r| r.get::<_, Vec<u8>>(0))
                .await
                .map_err(storage)?;
            rows.collect().await.map_err(storage)?
        };
        let mut checks = Vec::with_capacity(keys.len());
        for key in &keys {
            let kept = if existing {
                inner
                    .check_in_existing(
                        &schema,
                        table,
                        row,
                        key,
                        &Principal::registered(author),
                        operation,
                    )
                    .await?
            } else {
                inner
                    .check_in(
                        &schema,
                        table,
                        row,
                        key,
                        &Principal::registered(author),
                        operation,
                    )
                    .await?
            };
            let fresh = inner
                .check_in_fresh(
                    &schema,
                    table,
                    row,
                    key,
                    &Principal::registered(author),
                    operation,
                )
                .await?;
            checks.push((kept, fresh));
        }
        Ok(checks)
    }

    /// `author`'s plain `operation` check of `row`, which `table` does not
    /// hold, at the branch key `beside` is stored at: as a store runs it
    /// (kept plans) and compiled afresh. Each is `None` where it errs.
    pub async fn absent_policy_check_for_test(
        &self,
        table: &str,
        row: RowUuid,
        beside: RowUuid,
        author: AuthorSubject,
        operation: Operation,
    ) -> Result<(Option<bool>, Option<bool>), Error> {
        let _operation = self.write_operation().await;
        let schema = self.operation_schema();
        let inner = self.inner.without_overlay();
        let table = schema.table(table)?;
        let key: Vec<u8> = inner
            .conn
            .query_row(
                &format!("SELECT _branch FROM {} WHERE id = ?1", quote(&table.stored)),
                [beside.0.as_bytes().as_slice()],
                |r| r.get(0),
            )
            .await
            .map_err(storage)?;
        assert!(!inner.row_at(table, row, &key).await?, "{row:?} is stored");
        Ok((
            inner
                .check_in(
                    &schema,
                    table,
                    row,
                    &key,
                    &Principal::registered(author),
                    operation,
                )
                .await
                .ok(),
            inner
                .check_in_fresh(
                    &schema,
                    table,
                    row,
                    &key,
                    &Principal::registered(author),
                    operation,
                )
                .await
                .ok(),
        ))
    }

    /// How many (schema, table, operation, author) keys hold kept checks.
    pub fn check_plan_keys_for_test(&self) -> usize {
        self.inner.check_plans.borrow().plans.len()
    }

    /// Key kept checks as if every new schema took the address of the one
    /// it replaced.
    pub fn reuse_check_key_addresses_for_test(&self) {
        self.inner.check_plans.borrow_mut().reused_addresses = true;
    }

    /// Bound the kept checks at `cap` keys.
    pub fn set_check_plan_cap_for_test(&self, cap: usize) {
        self.inner.check_plans.borrow_mut().cap = cap;
    }
}

/// [`Store::version_at`]'s statement. A condition on `named` versions keeps
/// SQLite from searching by position, so a cut that names none leaves it
/// out: a row's history can be long, and the cut near its start.
fn version_at_sql(table: &str, named: bool) -> String {
    let named = match named {
        false => String::new(),
        true => format!(
            " OR {}",
            crate::compile::NamedVersions::condition("", "?4", "?5")
        ),
    };
    format!(
        "SELECT _clock, _writer FROM {} WHERE id = ?1 AND _branch = ?2 AND (_state & {STATE_AS_SENT}) = 0 \
         AND (_clock <= ?3{named}) ORDER BY _clock DESC, _writer DESC LIMIT 1",
        quote(&format!("{table}__h"))
    )
}

#[cfg(test)]
mod version_at_tests {
    use super::*;
    use jazz_model::model::public_schema::{ColumnType, SchemaBuilder, TableSchemaBuilder};

    /// The newest version of a row a cut sees, among accepted and pending
    /// ones, however many the cut names; two writers' pending versions
    /// share each position. Reached only through merges and branches at
    /// chosen positions otherwise, so the versions are stored directly. A
    /// cut that names none searches by position.
    #[test]
    fn a_cut_finds_the_newest_version_it_sees() {
        block_on(async {
            let schema = SchemaBuilder::new()
                .table(TableSchemaBuilder::new("notes").column("title", ColumnType::Text))
                .build();
            let db = Db::open(DbConfig::new(
                JazzSchema::new(&schema).unwrap(),
                DbIdentity {
                    node: crate::ids::NodeUuid::from_bytes([2; 16]),
                    author: AuthorSubject::SYSTEM,
                },
            ))
            .await
            .unwrap();
            let title = |text: &str| BTreeMap::from([("title".into(), Value::String(text.into()))]);
            let row = RowUuid::from_bytes([3; 16]);
            let at_row = InsertOptions {
                row_id: Some(row),
                ..Default::default()
            };
            db.insert("notes", title("old"), at_row).await.unwrap();
            db.update("notes", row, title("new"), Default::default())
                .await
                .unwrap();
            let store = db.inner.as_ref();
            let table = store.owner().table("notes").unwrap().stored.clone();
            let history = quote(&format!("{table}__h"));

            // One superseded version is there: store it again at each rank.
            let writers = [([5; 16], 7), ([6; 16], 9)];
            let pending = |n: i64| Pos::from_t(sync::band_start(sync::PENDING) + n);
            let mut stored: Vec<sync::Rank> =
                (1..=60).map(|n| (Pos::from_t(10 * n), None)).collect();
            for n in 1..=60 {
                stored.extend(writers.map(|writer| (pending(n), Some(writer))));
            }
            let run = async |sql: String| store.exec(&sql, crate::storage::params![]).await;
            run(format!("CREATE TEMP TABLE one AS SELECT * FROM {history}"))
                .await
                .unwrap();
            run(format!("DELETE FROM {history}")).await.unwrap();
            let bytes = |writer: Option<([u8; 16], u64)>| {
                writer.map_or_else(Vec::new, |(node, tx)| sync::writer_bytes(node, tx))
            };
            for (at, writer) in &stored {
                store
                    .exec(
                        "UPDATE one SET _clock = ?1, _writer = ?2",
                        crate::storage::params![at.t(), bytes(*writer)],
                    )
                    .await
                    .unwrap();
                run(format!("INSERT INTO {history} SELECT * FROM one"))
                    .await
                    .unwrap();
            }

            let accepted = |n: i64| (Pos::from_t(10 * n), None);
            let mine = |n: i64| (pending(n), Some(writers[0]));
            let theirs = |n: i64| (pending(n), Some(writers[1]));
            let cuts: Vec<Vec<sync::Rank>> = vec![
                vec![],
                vec![accepted(40)],
                (21..=40).map(accepted).collect(),
                (1..=30).map(mine).collect(),
                (1..=30).map(theirs).collect(),
                (21..=40).map(accepted).chain((1..=30).map(mine)).collect(),
                // Named, but not among this row's versions.
                (1..=30).map(|n| (Pos::from_t(10 * n + 5), None)).collect(),
                (1..=30).map(|n| (pending(n), Some(([9; 16], 1)))).collect(),
            ];
            for extra in cuts {
                let cut = Cut {
                    extra,
                    ..Cut::at(Pos::from_t(200))
                };
                let expected = stored
                    .iter()
                    .filter(|version| version.0 <= cut.seq || cut.extra.contains(version))
                    .map(|(at, writer)| (*at, bytes(*writer)))
                    .max_by_key(|(at, writer)| (at.t(), writer.clone()));
                assert!(expected.is_some());
                let found = store.version_at(&table, row, &[], &cut).await.unwrap();
                assert_eq!(found, expected, "{:?}", cut.extra);
            }

            let plan: Vec<String> = store
                .conn
                .prepare(
                    &format!("EXPLAIN QUERY PLAN {}", version_at_sql(&table, false)),
                    true,
                )
                .unwrap()
                .query_map(
                    crate::storage::params![row.0.as_bytes().to_vec(), Vec::<u8>::new(), 200i64],
                    |r| r.get(3),
                )
                .await
                .unwrap()
                .collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                plan,
                [format!(
                    "SEARCH {table}__h USING PRIMARY KEY (id=? AND _branch=? AND _clock<?)"
                )]
            );
        });
    }
}

#[cfg(test)]
mod check_plan_tests {
    use super::*;

    async fn namespace_replica() -> (Db, RowUuid, AuthorSubject) {
        use jazz_model::model::public_schema::{
            ColumnType, PolicyValue, SchemaBuilder, TablePolicies, TableSchemaBuilder,
        };

        let schema = SchemaBuilder::new()
            .table(
                TableSchemaBuilder::new("notes")
                    .column("scope", ColumnType::Uuid)
                    .policies(TablePolicies::new().with_delete(PolicyExpr::Cmp {
                        column: "scope".into(),
                        op: CmpOp::Eq,
                        value: PolicyValue::TableIdentity {
                            table: "notes".into(),
                        },
                    })),
            )
            .build();
        let alice = AuthorSubject::for_test_bytes([1; 16]);
        let db = Db::open(DbConfig::new(
            JazzSchema::new(&schema).unwrap(),
            DbIdentity {
                node: crate::ids::NodeUuid::from_bytes([2; 16]),
                author: AuthorSubject::SYSTEM,
            },
        ))
        .await
        .unwrap();
        let store = db.inner.as_ref();
        let version = store.owner_version.get();
        let digest = crate::names::names_digest(store.names().get(&version).unwrap());
        store
            .mirror_catalogue(
                None,
                vec![],
                vec![],
                vec![],
                &[(*version.as_bytes(), digest)],
            )
            .await
            .unwrap();
        let row = RowUuid::from_bytes([3; 16]);
        let scope =
            crate::names::identity([7; 16], &store.owner().table("notes").unwrap().stored, None);
        db.insert(
            "notes",
            BTreeMap::from([("scope".into(), Value::Uuid(scope))]),
            InsertOptions {
                row_id: Some(row),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        (db, row, alice)
    }

    /// Alice's replica denies a delete until the authority namespace arrives.
    /// Comparing its kept check with a fresh compile requires the store's test oracle.
    #[test]
    fn kept_check_grants_after_the_namespace_arrives() {
        block_on(async {
            let (db, row, alice) = namespace_replica().await;
            let check = || db.policy_check_for_test("notes", row, alice, Operation::Delete, false);
            assert_eq!(check().await.unwrap(), [(false, false)]);
            db.inner
                .mirror_catalogue(Some([7; 16]), vec![], vec![], vec![], &[])
                .await
                .unwrap();
            assert_eq!(check().await.unwrap(), [(true, true)]);
        });
    }

    /// Rolling back Alice's first read of an already committed namespace preserves her grant.
    /// The store-level test commits the namespace in its own scope and controls the read's
    /// savepoint.
    #[test]
    fn rolling_back_a_read_keeps_the_committed_namespace() {
        block_on(async {
            let (db, row, alice) = namespace_replica().await;
            let store = db.inner.as_ref();
            store
                .conn
                .db_scope_then("seed", async || {
                    store.persist_namespace([7; 16]).await.unwrap();
                    crate::storage::Scoped::Keep(())
                })
                .await
                .unwrap();
            // An empty rolled-back scope forgets what the store knows, so
            // the read below goes to the stored metadata.
            store
                .conn
                .db_scope_then("forget", async || crate::storage::Scoped::Undo(()))
                .await
                .unwrap();
            store
                .conn
                .db_scope_then("namespace", async || {
                    assert_eq!(store.stored_namespace().await.unwrap(), Some([7; 16]));
                    crate::storage::Scoped::Undo(())
                })
                .await
                .unwrap();
            assert_eq!(
                db.policy_check_for_test("notes", row, alice, Operation::Delete, false)
                    .await
                    .unwrap(),
                [(true, true)]
            );
        });
    }

    fn key(table: &str) -> CheckKey {
        CheckKey {
            namespace: None,
            schema: 0,
            version: crate::ids::SchemaVersionId::from_bytes([0; 16]),
            bundle: None,
            stored_names: false,
            governing: None,
            table: table.to_owned(),
            operation: Operation::Select,
            author: AuthorSubject::SYSTEM,
        }
    }

    fn claims(role: &str) -> Option<BTreeMap<String, Value>> {
        Some(BTreeMap::from([(
            "role".to_owned(),
            Value::String(role.to_owned()),
        )]))
    }

    fn plan(role: &str, epoch: u64) -> Rc<CheckPlan> {
        Rc::new(CheckPlan {
            claims: claims(role),
            epoch,
            sql: role.to_owned(),
            params: Vec::new(),
            constant: false,
        })
    }

    fn kept(plans: &CheckPlans, table: &str, role: &str, epoch: u64) -> bool {
        plans
            .get(&key(table), claims(role).as_ref(), epoch)
            .is_some_and(|plan| plan.sql == role)
    }

    /// A key keeps its last two claim sets, the newest displacing the
    /// oldest, and only plans of the current tag epoch.
    #[test]
    fn a_key_keeps_its_last_two_claim_sets_of_one_epoch() {
        let mut plans = CheckPlans::default();
        plans.put(key("docs"), plan("a", 1));
        plans.put(key("docs"), plan("b", 1));
        assert!(kept(&plans, "docs", "a", 1) && kept(&plans, "docs", "b", 1));
        assert!(!kept(&plans, "docs", "a", 2), "another epoch");
        assert!(!kept(&plans, "docs", "c", 1), "other claims");
        assert!(!kept(&plans, "teams", "a", 1), "another key");
        plans.put(key("docs"), plan("c", 1));
        assert!(!kept(&plans, "docs", "a", 1), "the oldest left");
        assert!(kept(&plans, "docs", "b", 1) && kept(&plans, "docs", "c", 1));
        // The same claims again replace their plan, not the other one.
        plans.put(key("docs"), plan("b", 1));
        assert!(kept(&plans, "docs", "b", 1) && kept(&plans, "docs", "c", 1));
        plans.put(key("docs"), plan("b", 2));
        assert!(kept(&plans, "docs", "b", 2));
        assert!(!kept(&plans, "docs", "c", 1) && !kept(&plans, "docs", "c", 2));
        assert_eq!(plans.plans[&key("docs")].len(), 1, "stale epochs left");
    }

    /// A new key at the cap forgets every kept check; a kept key's new plan
    /// does not.
    #[test]
    fn a_new_key_at_the_cap_forgets_the_rest() {
        let mut plans = CheckPlans {
            cap: 2,
            ..Default::default()
        };
        plans.put(key("a"), plan("r", 1));
        plans.put(key("b"), plan("r", 1));
        plans.put(key("b"), plan("s", 1));
        assert!(
            kept(&plans, "a", "r", 1) && kept(&plans, "b", "r", 1) && kept(&plans, "b", "s", 1)
        );
        plans.put(key("c"), plan("r", 1));
        assert_eq!(plans.plans.len(), 1);
        assert!(kept(&plans, "c", "r", 1) && !kept(&plans, "a", "r", 1));
    }
}

/// White-box on purpose: how many commits a store's DDL costs, and that a
/// failing statement undoes the statements before it, are not visible
/// through the public API (a store that fails to open is just an error).
#[cfg(test)]
mod execute_script_tests {
    use super::execute_script;
    use crate::options::block_on;
    use crate::storage::{Scoped, SqlConnection, Storage};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// `tables` tables, each with an index and a trigger whose body holds
    /// a `;` (so the script is not split inside it).
    fn script(tables: usize) -> String {
        (0..tables)
            .map(|i| {
                format!(
                    "CREATE TABLE t{i} (a, b); CREATE INDEX t{i}_a ON t{i}(a); \
                     CREATE TRIGGER t{i}_tr AFTER INSERT ON t{i} BEGIN SELECT 1; END;"
                )
            })
            .collect()
    }

    fn objects(storage: &Storage<impl SqlConnection>) -> i64 {
        block_on(storage.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name LIKE 't%'",
            [],
            |r| r.get(0),
        ))
        .unwrap()
    }

    /// A schema's DDL is one commit (one sync of the file), however many
    /// statements it holds.
    #[test]
    fn a_script_commits_once() {
        fn check(owner: &str, storage: Storage<impl SqlConnection + Send>) {
            let commits = Arc::new(AtomicUsize::new(0));
            let counted = commits.clone();
            storage
                .commit_hook(Some(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    false
                }))
                .unwrap();
            block_on(execute_script(&storage, &script(50))).unwrap();
            assert_eq!(commits.load(Ordering::SeqCst), 1, "{owner}");
            assert_eq!(objects(&storage), 150, "{owner}");
        }
        check("native", Storage::open_in_memory().unwrap());
        check("managed", Storage::managed_emulation_in_memory().unwrap());
    }

    /// A failing statement undoes the whole script: no half-created schema.
    #[test]
    fn a_failed_script_leaves_nothing() {
        fn check(owner: &str, storage: Storage<impl SqlConnection + Send>) {
            let failing = format!("{} CREATE TABLE t0 (again);", script(3));
            assert!(
                crate::options::block_on(execute_script(&storage, &failing)).is_err(),
                "{owner}"
            );
            assert_eq!(objects(&storage), 0, "{owner}");
            assert!(storage.is_autocommit(), "{owner}");
        }
        check("native", Storage::open_in_memory().unwrap());
        check("managed", Storage::managed_emulation_in_memory().unwrap());
    }

    /// Inside a caller's scope the script commits, or is undone, with it.
    #[test]
    fn a_script_inside_a_scope_goes_with_it() {
        fn check(owner: &str, storage: Storage<impl SqlConnection + Send>) {
            block_on(storage.scope_then("caller", async |storage| {
                execute_script(storage, &script(2)).await.unwrap();
                assert!(!storage.is_autocommit(), "{owner}");
                Scoped::Undo(())
            }))
            .unwrap();
            assert_eq!(objects(&storage), 0, "{owner}");
        }
        check("native", Storage::open_in_memory().unwrap());
        check("managed", Storage::managed_emulation_in_memory().unwrap());
    }
}

#[cfg(test)]
mod independent_state_tests {
    use super::*;
    use jazz_model::model::public_schema::SchemaBuilder;

    /// Alice can allocate IDs and access host settings and events while execution
    /// owns the operation lease. This unit test holds the private lease to model
    /// a suspended database operation deterministically.
    #[test]
    fn host_state_does_not_borrow_execution_state() {
        let identity = DbIdentity {
            node: crate::ids::NodeUuid::from_bytes([1; 16]),
            author: AuthorSubject::SYSTEM,
        };
        let schema = JazzSchema::new(&SchemaBuilder::new().build()).unwrap();
        let db = block_on(Db::open(
            DbConfig::new(schema, identity).with_id_source(SeededRowIdSource::new(42)),
        ))
        .unwrap();
        let mut expected = SeededRowIdSource::new(42);
        let execution = db.inner.as_ref();
        let _operation = block_on(execution.acquire_operation());
        db.check_serves(AuthorSubject::SYSTEM).unwrap();
        assert_eq!(db.next_row_id(), expected.next_row_id());
        assert_eq!(
            execution.ids.borrow_mut().next_row_id(),
            expected.next_row_id()
        );
        assert_eq!(db.next_row_id(), expected.next_row_id());
        execution.authority.set(true);
        assert!(db.is_authority());
        db.require_session_pins();
        assert!(execution.pins_required.get());
        let policy = LargeValueStagingPolicy {
            max_age_ms: 123,
            ..Default::default()
        };
        db.set_large_value_staging_policy(policy);
        assert_eq!(db.inner.staging_policy.get().max_age_ms, 123);
        db.set_slow_query_threshold(None);
        assert!(db.take_slow_queries().0.is_empty());
        assert!(db.take_merge_fallbacks().0.is_empty());
        db.track_upstream_rejections();
        execution
            .upstream_rejections
            .borrow_mut()
            .as_mut()
            .unwrap()
            .push(UpstreamRejection {
                writer: [1; 16],
                seq: 1,
                error: rejected("refused"),
                serializable: false,
                rows: Vec::new(),
            });
        assert_eq!(db.take_upstream_rejections().len(), 1);
        assert!(db.take_upstream_rejections().is_empty());
        db.track_closed_subscribers();
        assert!(execution.closed.borrow().is_some());
        assert!(db.take_closed_subscribers().is_empty());
        assert_eq!(db.chunk_fetches_answered(), execution.chunks.answered());
    }
}

/// A text-merging column pinned to a merge-function version this build does
/// not implement: refused, never merged by another version (E2EE §5.7).
fn unsupported_merge_fn(table: &str, column: &str, unsupported: jazz_text::Unsupported) -> Error {
    Error::with_reason(
        ErrorCode::WriteRejected,
        crate::options::Reason::UnsupportedMergeFunction,
        format!("{table}.{column}: {unsupported}"),
    )
}

#[cfg(test)]
mod relation_level_tests {
    use super::*;
    use crate::options::block_on;
    use crate::query::{ArraySubquery, Query};
    use jazz_model::model::public_schema::{ColumnType, SchemaBuilder, TableSchemaBuilder};

    /// A level whose parent values mix blobs with other values can't share
    /// one bound list, so it reads one statement per distinct value; the
    /// level below it still reads in one statement, and every parent gets
    /// what nesting one row at a time gives it.
    ///
    /// This is a white-box test of [`Store::relation_level`] because the
    /// public API can't build such a level: its parent values all decode
    /// by one declared column type, so they are all blobs or none are.
    ///
    /// ```
    /// parents (blob, blob, text, blob again) ──1 stmt per value──► items
    ///                                                                └──1 stmt──► tags of every item
    /// ```
    #[test]
    fn mixed_blob_parents_read_per_value_and_the_level_below_batches() {
        let schema = SchemaBuilder::new()
            .table(TableSchemaBuilder::new("parents").column("k", ColumnType::Bytea))
            .table(TableSchemaBuilder::new("items").column("key", ColumnType::Bytea))
            .table(
                TableSchemaBuilder::new("tags")
                    .column("item", ColumnType::Uuid)
                    .column("label", ColumnType::Text),
            )
            .build();
        let db = block_on(Db::open(DbConfig::new(
            JazzSchema::new(&schema).unwrap(),
            DbIdentity {
                node: crate::ids::NodeUuid::from_bytes([0x36; 16]),
                author: AuthorSubject::SYSTEM,
            },
        )))
        .unwrap();
        let insert = |table: &str, row: RowUuid, values: Vec<(&str, Value)>| {
            block_on(
                db.insert(
                    table,
                    values
                        .into_iter()
                        .map(|(name, value)| (name.to_owned(), value))
                        .collect(),
                    InsertOptions {
                        row_id: Some(row),
                        ..Default::default()
                    },
                ),
            )
            .unwrap();
        };
        let mut items = 0;
        for (key, count) in [(&b"a"[..], 2), (&b"b"[..], 3)] {
            for _ in 0..count {
                items += 1;
                let item = RowUuid::from_bytes([items; 16]);
                insert("items", item, vec![("key", Value::Bytes(key.to_vec()))]);
                for t in 0..2 {
                    insert(
                        "tags",
                        RowUuid::from_bytes([0x80 + items * 2 + t; 16]),
                        vec![
                            ("item", Value::Uuid(item.0)),
                            ("label", Value::String(format!("tag {t} of {items}"))),
                        ],
                    );
                }
            }
        }
        block_on(db.tick()).unwrap();

        let query = Query::from("parents").array_subquery(
            ArraySubquery::new("items", "items", "key", "k")
                .nested(ArraySubquery::new("tags", "tags", "item", "id")),
        );
        let prepared = db.prepare_query(&query).unwrap();
        let array = &prepared.query.array_subqueries[0];
        // Three distinct values, one of them text, and a blob repeated.
        let parents = [
            Value::Bytes(b"a".to_vec()),
            Value::Bytes(b"b".to_vec()),
            Value::String("a".to_owned()),
            Value::Bytes(b"a".to_vec()),
            Value::Nullable(None),
        ];
        let store = db.inner.as_ref();
        let read = ReadSpec::default();
        let level = |batch: bool| {
            set_relation_batch_for_test(batch);
            take_query_statements_for_test();
            let nodes = block_on(async {
                let namespace = store.read_namespace(&prepared).await.unwrap();
                let mut run = RelationRun::new(store, &prepared, None, &read, namespace);
                store.relation_level(&mut run, array, &parents).await
            })
            .unwrap();
            (nodes, take_query_statements_for_test())
        };
        let (per_row, per_row_statements) = level(false);
        let (batched, batched_statements) = level(true);
        set_relation_batch_for_test(true);

        assert_eq!(batched, per_row);
        let counts: Vec<usize> = batched.iter().map(Vec::len).collect();
        assert_eq!(counts, [2, 3, 0, 2, 0]);
        for item in batched.iter().flatten() {
            let ResultRelation::Array(tags) = &item.relations["tags"] else {
                panic!("expected an array relation");
            };
            assert_eq!(tags.len(), 2);
        }
        // The items per distinct value, then every item's tags at once.
        assert_eq!(batched_statements, 3 + 1);
        // Nesting per row reads each item's tags by itself.
        assert_eq!(per_row_statements, 3 + 5);
    }
}
