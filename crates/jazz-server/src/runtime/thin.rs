//! Thin sessions (SPEC 8.14): connections that hold no replica. The owner
//! evaluates their queries under the session's identity and claims, sends
//! finished results, and runs their writes as that session.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use jazz::binding_codec;
use jazz::binding_host::{
    EventChunk, TransactionKind, decode_cells, decode_schema, delete_options, event_chunk,
    insert_options, open_transaction, read_opts, restore_options, update_options, upsert_options,
};
use jazz::db::{
    Db, Error, ErrorCode, LargeValueUpdate, OriginWrite, SerializedReadResult,
    StreamingMutationKind, StreamingValueUpload, SubscriptionEvent, SubscriptionStream,
    UpdateOptions, WriteHandle, WriteIdentity, block_on,
};
use jazz::ids::{AuthorSubject, RowUuid, SchemaVersionId};
use jazz::model::transaction::OpenTransactionId;
use jazz::protocol::{BranchSelector, BranchViewBase};
use jazz::records::Value;
use jazz::thin::{ThinBody, ThinOp, ThinRequest, ThinResponse};
use jazz::wire::{WireErrorCode, WireFrame, WireRetry, encode_frame};
use tokio::sync::mpsc as tokio_mpsc;

use super::{Egress, Outbound, Owner, SESSION_QUEUE_BUDGET, ServerSession, ThinIngress};

/// A transaction a thin session began and has not ended.
struct ThinTransaction {
    serializable: bool,
    /// The first staged write refused for its row's state: the commit
    /// reports it instead of committing.
    refused: Option<Error>,
}

/// A request that waits for offloaded large-value nodes the chunk store's
/// fetch lane is reading, with the ingress room it was admitted in: the
/// session sends nothing more until it ran.
/// Or a request a read worker is serving: it is answered when the
/// worker is done (`Owner::collect_pooled_thin`).
struct Parked {
    request: ThinRequest,
    _ingress: ThinIngress,
    /// [`Db::chunk_fetches_answered`] when it last ran: it runs again
    /// only once a fetch was answered since.
    ran_at: u64,
    /// The read worker serving it; dropped (with the session) to cancel.
    #[cfg(feature = "native")]
    reading: Option<jazz::db::read_pool::ReadTicket<PooledAnswer>>,
    /// In shadow mode, the store's [`Db::seq_high_water`] and cache
    /// generation when it was handed to a worker: if nothing committed or
    /// changed a cache since, the store thread answers it too and the
    /// answers must match.
    #[cfg(feature = "native")]
    shadow: Option<(u64, u64)>,
}

impl Parked {
    fn waiting(request: ThinRequest, ingress: ThinIngress, ran_at: u64) -> Self {
        Self {
            request,
            _ingress: ingress,
            ran_at,
            #[cfg(feature = "native")]
            reading: None,
            #[cfg(feature = "native")]
            shadow: None,
        }
    }

    #[cfg(feature = "native")]
    fn reading(&self) -> bool {
        self.reading.is_some()
    }

    #[cfg(not(feature = "native"))]
    fn reading(&self) -> bool {
        false
    }
}

/// A read worker's answer to a thin query, and whether it waited for
/// offloaded nodes (the store thread then runs it, as it fetches them).
#[cfg(feature = "native")]
type PooledAnswer = (ThinBody, bool);

/// A large value a thin session is uploading in chunks.
struct ThinStream<
    #[cfg(feature = "native")] C: jazz::storage::SqlConnection + Send = jazz::storage::DefaultConnection,
    #[cfg(not(feature = "native"))] C: jazz::storage::SqlConnection + Send,
> {
    upload: StreamingValueUpload<C>,
    mutation: StreamingMutationKind,
    table: String,
    row: RowUuid,
    cells: BTreeMap<String, Value>,
    column: String,
    updated_at_ms: Option<u64>,
    head: Option<BranchSelector>,
    base: Option<BranchViewBase>,
    transaction: Option<OpenTransactionId>,
}

/// Observes a thin session's registration changes (see [`ThinRegistration`]).
pub type ThinRegistrationObserver = std::rc::Rc<dyn Fn(ThinRegistration)>;

/// Changes to thin session state that can survive an idle host.
pub enum ThinRegistration<'a> {
    Schema(SchemaVersionId),
    Subscribe { id: u64, op: &'a ThinOp },
    Remove(u64),
}

pub(super) struct ThinSession<
    #[cfg(feature = "native")] C: jazz::storage::SqlConnection + Send = jazz::storage::DefaultConnection,
    #[cfg(not(feature = "native"))] C: jazz::storage::SqlConnection + Send,
> {
    pub(super) observer: Option<ThinRegistrationObserver>,
    pub(super) features: jazz::wire::WireFeatures,
    identity: AuthorSubject,
    /// The identity's claims, bound to every read; `None` for SYSTEM.
    claims: Option<BTreeMap<String, Value>>,
    /// The published permissions bundle its backend pinned it to: its
    /// reads and writes are governed by that bundle's policies.
    bundle: Option<jazz::catalogue::BundleId>,
    /// The schema version the client declared.
    version: Option<SchemaVersionId>,
    /// Live queries, by the id of the request that opened them.
    subscriptions: BTreeMap<u64, SubscriptionStream<C>>,
    /// Open transactions; they end with the session.
    transactions: BTreeMap<OpenTransactionId, ThinTransaction>,
    /// Large-value uploads, by the id of the request that began them.
    streams: BTreeMap<u64, ThinStream<C>>,
    /// Answers produced while the session's egress budget is spent.
    held: Vec<ThinResponse>,
    /// Requests that wait, in order, behind the first, which waits for
    /// offloaded nodes ([`Owner::retry_parked_thin`]).
    parked: VecDeque<Parked>,
    /// The live query the next pump drains first, so one busy query
    /// cannot keep the others' events waiting.
    next_subscription: u64,
    output: tokio_mpsc::UnboundedSender<Outbound>,
    egress: Arc<Egress>,
    /// Whether its client is reading.
    clock: super::ReadClock,
}

impl<C: jazz::storage::SqlConnection + Send> ThinSession<C> {
    /// Requests waiting in the session's queue, read on workers or not.
    #[cfg(all(test, feature = "native"))]
    pub(super) fn queued(&self) -> usize {
        self.parked.len()
    }

    pub(super) fn new(
        identity: AuthorSubject,
        claims: Option<BTreeMap<String, Value>>,
        bundle: Option<jazz::catalogue::BundleId>,
        output: tokio_mpsc::UnboundedSender<Outbound>,
        egress: Arc<Egress>,
    ) -> Self {
        Self {
            observer: None,
            features: 0,
            identity,
            claims,
            bundle,
            version: None,
            subscriptions: BTreeMap::new(),
            transactions: BTreeMap::new(),
            streams: BTreeMap::new(),
            held: Vec::new(),
            parked: VecDeque::new(),
            next_subscription: 0,
            output,
            egress,
            clock: super::ReadClock::default(),
        }
    }

    /// How far its client is behind the minimum read rate with its egress
    /// at the budget, if it is ([`super::ReadClock`]).
    pub(super) fn stalled_for(
        &self,
        now: web_time::Instant,
        min_rate: u64,
    ) -> Option<std::time::Duration> {
        self.clock.check(&self.egress, now, min_rate)
    }

    /// Output it holds in server memory: handed to the socket side, not yet
    /// written.
    /// (Its live queries' undelivered events are bounded in the core,
    /// which coalesces a backlog past its limit.)
    pub(super) fn undrained(&self) -> usize {
        self.egress.load(Ordering::Acquire)
    }

    /// Tell the client its session ends with `error`.
    pub(super) fn fail(&self, error: jazz::wire::WireError) {
        let _ = self.output.send((Err(error), 0));
    }

    fn has_room(&self) -> bool {
        self.egress.load(Ordering::Acquire) < SESSION_QUEUE_BUDGET
    }

    /// Send `responses` as one batch. False once the socket side is gone.
    fn send(&self, responses: Vec<ThinResponse>) -> bool {
        let mut frames = Vec::with_capacity(responses.len());
        for response in responses {
            match self.encode(response) {
                Some(encoded) => frames.extend(encoded),
                None => return false,
            }
        }
        self.send_frames(frames)
    }

    /// `response` on the wire ([`encode_fitting`]); `None` once the session
    /// was closed because it could not be encoded.
    fn encode(&self, response: ThinResponse) -> Option<Vec<Vec<u8>>> {
        encode_fitting(&self.output, response).map(|(frames, _)| frames)
    }

    /// Send encoded `frames` as one batch, counted against the egress
    /// budget. False once the socket side is gone.
    fn send_frames(&self, frames: Vec<Vec<u8>>) -> bool {
        if frames.is_empty() {
            return true;
        }
        let bytes = frames.iter().map(Vec::len).sum::<usize>();
        self.egress.fetch_add(bytes, Ordering::AcqRel);
        self.clock.handed(bytes);
        self.output.send((Ok(frames), bytes)).is_ok()
    }

    pub(super) fn has_unfinished_work(&self) -> bool {
        !self.transactions.is_empty()
            || !self.streams.is_empty()
            || !self.parked.is_empty()
            || !self.held.is_empty()
    }

    /// End what the session left open: its transactions roll back, its
    /// uploads are dropped.
    fn release(self, db: &Db<C>) {
        for id in self.transactions.into_keys() {
            let _ = db.abandon_transaction_handle(id);
        }
        for stream in self.streams.into_values() {
            let _ = block_on(db.abort_streaming_value_upload(stream.upload));
        }
    }
}

/// A core error's answer. Its `code` is the stable snake_case
/// [`ErrorCode::as_str`] name that the native bindings also expose as
/// `error.code`, so a thin and a local-first client report the same code for
/// the same error (`transaction_conflict`, `storage`, ...).
fn error_body(error: &Error) -> ThinBody {
    ThinBody::Error {
        code: error.code.as_str().to_owned(),
        message: error.message.clone(),
    }
}

/// Whether `error` is a read or write waiting for offloaded large-value
/// nodes the chunk store has not answered yet.
fn waits_on_nodes(error: &Error) -> bool {
    error.reason == Some(jazz::db::Reason::MissingChunks)
}

/// Requests that may wait for offloaded nodes and run again once they
/// landed: reads, and row writes (a write that waits wrote nothing).
fn waits_for_chunks(op: &ThinOp) -> bool {
    matches!(
        op,
        ThinOp::Query { .. }
            | ThinOp::Insert { .. }
            | ThinOp::Update { .. }
            | ThinOp::Upsert { .. }
            | ThinOp::Delete { .. }
            | ThinOp::Restore { .. }
            | ThinOp::UpdateLargeValues { .. }
            | ThinOp::UpdateLargeValuesWithOptions { .. }
    )
}

fn argument(message: impl Into<String>) -> ThinBody {
    ThinBody::Error {
        code: "Argument".to_owned(),
        message: message.into(),
    }
}

fn host_error(error: jazz::binding_host::HostError) -> ThinBody {
    match error {
        jazz::binding_host::HostError::Engine(error) => error_body(&error),
        jazz::binding_host::HostError::Argument(message) => argument(message),
    }
}

/// Options as the bindings take them; empty bytes are no options.
fn options_json(options: &[u8]) -> Result<serde_json::Value, ThinBody> {
    if options.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_slice(options).map_err(|error| argument(format!("invalid options: {error}")))
}

/// Every thin write runs as the session: options may not name an author
/// or attribution of their own.
fn as_session(identity: &mut WriteIdentity, session: &WriteIdentity) -> Result<(), ThinBody> {
    if *identity != WriteIdentity::Database {
        return Err(argument(
            "thin writes run as the session; options name no author or attribution",
        ));
    }
    *identity = session.clone();
    Ok(())
}

/// What a thin session's writes run as: its identity with its own claims,
/// which another session of the same account may hold differently, so
/// they are named with each write rather than read from the identity. A
/// SYSTEM session holds none: its writes are unchecked.
fn writer(identity: AuthorSubject, claims: Option<&BTreeMap<String, Value>>) -> WriteIdentity {
    WriteIdentity::session(identity, claims.cloned().unwrap_or_default())
}

/// A standalone write's `writeKey` option: the thin client's own id for
/// it, `{ "node": <32 hex digits>, "seq": <its counter> }` (SPEC 8 §8.14).
/// A client that names one may resend the write after a lost answer.
fn write_key(options: &serde_json::Value) -> Result<Option<jazz::tx::TxId>, ThinBody> {
    let Some(key) = options.get("writeKey").filter(|key| !key.is_null()) else {
        return Ok(None);
    };
    let node = key
        .get("node")
        .and_then(serde_json::Value::as_str)
        .and_then(hex_node);
    let seq = key.get("seq").and_then(serde_json::Value::as_u64);
    match (node, seq) {
        (Some(node), Some(seq)) => Ok(Some(jazz::tx::TxId::new(
            jazz::time::TxTime(seq),
            jazz::ids::NodeUuid::from_bytes(node),
        ))),
        _ => Err(argument(
            "writeKey names the client's node as 32 hex digits and its write's seq",
        )),
    }
}

/// 32 hex digits as 16 bytes. The input is the client's: it is read as
/// bytes, so any other text (a sign, a multibyte character) is refused, not
/// sliced.
fn hex_node(hex: &str) -> Option<[u8; 16]> {
    let digits = hex.as_bytes();
    if digits.len() != 32 {
        return None;
    }
    let digit = |d: u8| (d as char).to_digit(16).map(|v| v as u8);
    let mut node = [0u8; 16];
    for (byte, pair) in node.iter_mut().zip(digits.as_chunks::<2>().0) {
        *byte = digit(pair[0])? << 4 | digit(pair[1])?;
    }
    Some(node)
}

/// A standalone write, as the client's own commit `key` when it names one:
/// a resend of a write the server already made is answered as written
/// without writing again, with `seq` 0 (SPEC 8 §8.14).
fn written_once<C: jazz::storage::SqlConnection + Send>(
    db: &Db<C>,
    key: Option<jazz::tx::TxId>,
    author: AuthorSubject,
    row: RowUuid,
    noted: &mut impl FnMut(Result<WriteHandle, Error>) -> Result<WriteHandle, Error>,
    write: impl AsyncFnOnce(&Db<C>) -> Result<WriteHandle, Error>,
) -> ThinBody {
    let Some(key) = key else {
        return written(noted(block_on(write(db))));
    };
    match block_on(db.write_as_origin(key, &author, write)) {
        Ok(OriginWrite::Written(handle)) => written(Ok(handle)),
        Ok(OriginWrite::Repeat) => ThinBody::Written {
            row: *row.as_bytes(),
            seq: 0,
        },
        Err(error) => written(noted(Err(error))),
    }
}

fn written(write: Result<WriteHandle, Error>) -> ThinBody {
    match write {
        Ok(write) => ThinBody::Written {
            row: *write.row_uuid().as_bytes(),
            seq: write.mergeable_tx_id(),
        },
        Err(error) => error_body(&error),
    }
}

/// A staged write's answer. A refusal decided by the row's stored state, or
/// a serializable conflict, does not fail the call: the transaction stays
/// open and its commit reports the first one (as for the bindings).
fn staged(
    transaction: &mut ThinTransaction,
    row: RowUuid,
    write: Result<WriteHandle, Error>,
) -> ThinBody {
    match write {
        Ok(_) => ThinBody::Staged {
            row: *row.as_bytes(),
        },
        Err(error)
            if error.is_apply_time_rejection() || error.code == ErrorCode::TransactionConflict =>
        {
            transaction.refused.get_or_insert(error);
            ThinBody::Staged {
                row: *row.as_bytes(),
            }
        }
        Err(error) => error_body(&error),
    }
}

fn streaming_mutation(mutation: &str) -> Result<StreamingMutationKind, ThinBody> {
    match mutation {
        "insert" => Ok(StreamingMutationKind::Insert),
        "update" => Ok(StreamingMutationKind::Update),
        "upsert" => Ok(StreamingMutationKind::Upsert),
        _ => Err(argument("unknown streaming mutation kind")),
    }
}

/// `updatedAtMs`, `head` and `base` of a streaming mutation.
type StreamOptions = (Option<u64>, Option<BranchSelector>, Option<BranchViewBase>);

/// `{ updatedAtMs?, head?, base? }` of a streaming mutation.
fn stream_options(options: &serde_json::Value) -> Result<StreamOptions, ThinBody> {
    let field = |name: &str| options.get(name).filter(|value| !value.is_null()).cloned();
    if field("author").is_some() || field("attribution").is_some() {
        return Err(argument(
            "thin writes run as the session; options name no author or attribution",
        ));
    }
    let updated_at_ms = match field("updatedAtMs") {
        Some(value) => Some(
            value
                .as_u64()
                .ok_or_else(|| argument("updatedAtMs must be a nonnegative integer"))?,
        ),
        None => None,
    };
    let head = field("head")
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| argument(format!("invalid head: {error}")))?;
    let base = field("base")
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| argument(format!("invalid base: {error}")))?;
    if base.is_some() && head.is_none() {
        return Err(argument("streaming mutation base requires a branch head"));
    }
    Ok((updated_at_ms, head, base))
}

impl<C: jazz::storage::SqlConnection + Send> Owner<C> {
    pub(super) fn open_thin_session(
        &mut self,
        session: ServerSession,
        identity: AuthorSubject,
        claims: BTreeMap<String, Value>,
        bundle: Option<jazz::catalogue::BundleId>,
        output: tokio_mpsc::UnboundedSender<Outbound>,
        egress: Arc<Egress>,
    ) -> Result<(), jazz::db::Error> {
        // Admitted on the same terms as a sync session: a pinned bundle must
        // resolve here, and a createJazz app serves only pinned sessions.
        block_on(self.db.check_session_pin(identity, bundle.as_ref()))?;
        let claims = (identity != AuthorSubject::SYSTEM).then(|| {
            block_on(self.db.set_identity_claims(identity, claims.clone()));
            claims
        });
        self.thin.insert(
            session,
            ThinSession::new(identity, claims, bundle, output, egress),
        );
        Ok(())
    }

    /// End every thin session pinned to a bundle `ends` names, telling it
    /// `error` first. How many ended.
    pub(super) fn end_pinned_thin_sessions(
        &mut self,
        ends: &dyn Fn(&jazz::catalogue::BundleId) -> bool,
        error: &jazz::wire::WireError,
    ) -> usize {
        self.end_thin_matching(|thin| thin.bundle.as_ref().is_some_and(ends), error)
    }

    pub(super) fn end_incompatible_thin_sessions(
        &mut self,
        error: &jazz::wire::WireError,
    ) -> usize {
        self.end_thin_matching(
            |thin| thin.features & jazz::wire::FEATURE_NULL_DEFAULTS == 0,
            error,
        )
    }

    fn end_thin_matching(
        &mut self,
        ends: impl Fn(&ThinSession<C>) -> bool,
        error: &jazz::wire::WireError,
    ) -> usize {
        let ending: Vec<ServerSession> = self
            .thin
            .iter()
            .filter(|(_, thin)| ends(thin))
            .map(|(id, _)| *id)
            .collect();
        for id in &ending {
            let _ = self.thin[id].output.send((Err(error.clone()), 0));
            self.close_thin_session(*id);
        }
        ending.len()
    }

    /// Thin-client transactions open on this core, across its sessions:
    /// the only thing it may hold between the calls it serves, until the
    /// core stops running them (the app's backend runs them instead).
    #[cfg(all(test, feature = "native"))]
    pub(super) fn open_thin_transactions(&self) -> usize {
        self.thin.values().map(|thin| thin.transactions.len()).sum()
    }

    pub(super) fn close_thin_session(&mut self, session: ServerSession) {
        // Dropping the streams ends the subscriptions.
        if let Some(thin) = self.thin.remove(&session) {
            thin.release(&self.db);
        }
    }

    pub(super) fn thin_request(
        &mut self,
        session: ServerSession,
        request: ThinRequest,
        ingress: ThinIngress,
    ) {
        let Some(thin) = self.thin.get_mut(&session) else {
            return;
        };
        if !thin.parked.is_empty() {
            // Behind queries workers are reading, another query goes to a
            // worker too (a pipelined burst is read in parallel), up to
            // `SESSION_READS_IN_FLIGHT`.
            #[cfg(feature = "native")]
            if thin.parked.len() < super::read_workers::SESSION_READS_IN_FLIGHT
                && thin.parked.iter().all(Parked::reading)
                && let Some(ticket) = self.offload_thin(session, &request)
            {
                self.park_reading(session, request, ingress, ticket, false);
                return;
            }
            let Some(thin) = self.thin.get_mut(&session) else {
                return;
            };
            // Answered in order: it waits behind the parked ones.
            thin.parked
                .push_back(Parked::waiting(request, ingress, u64::MAX));
            return;
        }
        self.run_thin_request(session, request, ingress, false);
    }

    /// Serve `request` and answer it, or park it at the front of the
    /// session's queue while it waits for offloaded nodes: a thin session's
    /// reads and writes never fetch from a network chunk store on the store
    /// thread, which serves every session ([`Db::deferring_chunk_fetches`]).
    /// The fetch lane reads them; the next ticks try again. A fetch that
    /// fails answers with why, as reads of the node are refused until the
    /// fetch lane's backoff ends. A one-shot query goes to a read worker
    /// if there are any (parked until it answers), unless `on_writer`.
    /// Whether it was parked.
    fn run_thin_request(
        &mut self,
        session: ServerSession,
        request: ThinRequest,
        ingress: ThinIngress,
        on_writer: bool,
    ) -> bool {
        #[cfg(feature = "native")]
        if !on_writer && let Some(ticket) = self.offload_thin(session, &request) {
            self.park_reading(session, request, ingress, ticket, true);
            return true;
        }
        #[cfg(not(feature = "native"))]
        let _ = on_writer;
        let ran_at = self.db.chunk_fetches_answered();
        let (body, missing) = self.serve_thin(session, request.id, &request.op);
        if missing
            && waits_for_chunks(&request.op)
            && self.db.awaiting_chunks()
            && let Some(thin) = self.thin.get_mut(&session)
        {
            thin.parked
                .push_front(Parked::waiting(request, ingress, ran_at));
            return true;
        }
        drop(ingress);
        if let Some(body) = body {
            self.answer_thin(session, request.id, body);
        }
        false
    }

    /// Send `session` the answer to its request `id`, or hold it while the
    /// session is over its egress budget or holds earlier answers.
    fn answer_thin(&mut self, session: ServerSession, id: u64, body: ThinBody) {
        let response = ThinResponse { id, body };
        let Some(thin) = self.thin.get_mut(&session) else {
            return;
        };
        if thin.has_room() && thin.held.is_empty() {
            if !thin.send(vec![response]) {
                self.close_thin_session(session);
            }
        } else {
            thin.held.push(response);
        }
    }

    /// Run each session's parked requests again, in order, until one still
    /// waits for offloaded nodes; only once a fetch was answered since the
    /// first last ran. Each tick, before the chunk store's work is handed
    /// out, so what they want next goes out in the same tick.
    pub(super) fn retry_parked_thin(&mut self) {
        let answered = self.db.chunk_fetches_answered();
        let waiting: Vec<ServerSession> = self
            .thin
            .iter()
            .filter(|(_, thin)| {
                thin.parked
                    .front()
                    .is_some_and(|parked| !parked.reading() && parked.ran_at != answered)
            })
            .map(|(session, _)| *session)
            .collect();
        for session in waiting {
            self.run_parked(session);
        }
    }

    /// Run `session`'s parked requests, in order, until one parks again.
    /// One a worker is reading stops it: it is answered when the worker
    /// is done ([`Owner::collect_pooled_thin`]).
    fn run_parked(&mut self, session: ServerSession) {
        while let Some(thin) = self.thin.get_mut(&session) {
            if thin.parked.front().is_some_and(Parked::reading) {
                break;
            }
            let Some(Parked {
                request,
                _ingress,
                ran_at,
                ..
            }) = thin.parked.pop_front()
            else {
                break;
            };
            // One that waited for nodes runs where they are fetched.
            let on_writer = ran_at != u64::MAX;
            // Parked again: the ones behind it wait on.
            if self.run_thin_request(session, request, _ingress, on_writer) {
                break;
            }
        }
    }

    /// Serve one request: its answer, `None` when it has none yet (a live
    /// query answers from [`Owner::pump_thin`]), and whether it failed
    /// waiting for offloaded nodes.
    fn serve_thin(
        &mut self,
        session: ServerSession,
        id: u64,
        op: &ThinOp,
    ) -> (Option<ThinBody>, bool) {
        let mut missing = false;
        let body = self.serve_thin_into(session, id, op, &mut missing);
        (body, missing)
    }

    fn serve_thin_into(
        &mut self,
        session: ServerSession,
        id: u64,
        op: &ThinOp,
        missing: &mut bool,
    ) -> Option<ThinBody> {
        let thin = self.thin.get_mut(&session)?;
        if let ThinOp::Schema { schema } = op {
            // The version a replica built against this schema would declare.
            let version = match decode_schema(schema) {
                Ok(schema) => schema.version_id(),
                Err(error) => return Some(host_error(error)),
            };
            return Some(
                match block_on(self.db.pinned_view(version, thin.bundle.as_ref())) {
                    Err(error) => error_body(&error),
                    Ok(Some(_)) => {
                        thin.version = Some(version);
                        if let Some(observe) = &thin.observer {
                            observe(ThinRegistration::Schema(version));
                        }
                        ThinBody::Ok
                    }
                    Ok(None) => ThinBody::Error {
                        code: "SchemaNotDeployed".to_owned(),
                        message: "the client's schema version is not deployed to this server"
                            .to_owned(),
                    },
                },
            );
        }
        if let &ThinOp::Unsubscribe { subscription } = op {
            let removed = thin.subscriptions.remove(&subscription).is_some();
            // The live query's own id hears that it ended.
            if removed && let Some(observe) = &thin.observer {
                observe(ThinRegistration::Remove(subscription));
            }
            if removed && subscription != id {
                thin.held.push(ThinResponse {
                    id: subscription,
                    body: ThinBody::Closed,
                });
            }
            return Some(ThinBody::Ok);
        }
        let Some(version) = thin.version else {
            return Some(argument("a thin session declares its schema version first"));
        };
        // Resolved per request: an activation changes the policies that
        // govern the declared version (a pinned bundle's never change).
        let db = match block_on(self.db.pinned_view(version, thin.bundle.as_ref())) {
            Ok(db) => db,
            Err(error) => return Some(error_body(&error)),
        };
        let Some(db) = db else {
            return Some(no_longer_deployed());
        };
        let db = if waits_for_chunks(op) {
            db.deferring_chunk_fetches()
        } else {
            db
        };
        if let ThinOp::Subscribe { query, options } = op {
            if let Err(error) = open_subscription(&db, thin, id, query, options, false) {
                return Some(error);
            }
            if let Some(observe) = &thin.observer {
                observe(ThinRegistration::Subscribe { id, op });
            }
            return None;
        }
        match serve_thin_op(&db, thin, id, op, missing) {
            Ok(body) => body,
            Err(body) => Some(body),
        }
    }

    /// After a tick: every thin session's held answers and its live
    /// queries' new events, up to its egress budget. What does not fit
    /// waits (answers in `held`, events in their streams). A drain only
    /// stops early once the encoded batch fills the budget, so the egress
    /// it leaves is over budget and the client draining its socket below
    /// it queues the next tick ([`super::ServerRuntimeFrameStream::recv`]).
    pub(super) fn pump_thin(&mut self) {
        let mut gone = Vec::new();
        for (session, thin) in &mut self.thin {
            if !thin.has_room() {
                continue;
            }
            let sent = drain_thin(thin).is_some_and(|frames| thin.send_frames(frames));
            if !sent {
                gone.push(*session);
            }
        }
        for session in gone {
            self.close_thin_session(session);
        }
    }
}

/// `thin`'s held answers, then its live queries' events in turn from
/// [`ThinSession::next_subscription`], encoded until the batch fills the
/// session's egress budget. Answers that do not fit stay held. `None` once
/// the session was closed over a response it could not encode.
fn drain_thin<C: jazz::storage::SqlConnection + Send>(
    thin: &mut ThinSession<C>,
) -> Option<Vec<Vec<u8>>> {
    let room = SESSION_QUEUE_BUDGET.saturating_sub(thin.egress.load(Ordering::Acquire));
    let mut frames = Vec::new();
    let mut bytes = 0;
    let mut held = std::mem::take(&mut thin.held).into_iter();
    for response in held.by_ref() {
        let encoded = thin.encode(response)?;
        bytes += encoded.iter().map(Vec::len).sum::<usize>();
        frames.extend(encoded);
        if bytes >= room {
            break;
        }
    }
    thin.held = held.collect();
    if !thin.held.is_empty() {
        return Some(frames);
    }
    let cursor = thin.next_subscription;
    let order: Vec<u64> = thin
        .subscriptions
        .range(cursor..)
        .chain(thin.subscriptions.range(..cursor))
        .map(|(id, _)| *id)
        .collect();
    let mut ended = Vec::new();
    'streams: for id in order {
        let stream = thin.subscriptions.get_mut(&id).expect("listed above");
        while bytes < room {
            let Some(event) = stream.try_next_event() else {
                continue 'streams;
            };
            let (body, last) = event_body(event);
            let (encoded, refused) = encode_fitting(&thin.output, ThinResponse { id, body })?;
            // A refused event ends its query with the error; the session
            // and its other queries go on.
            let last = last || refused;
            if last {
                ended.push(id);
            }
            bytes += encoded.iter().map(Vec::len).sum::<usize>();
            frames.extend(encoded);
            if last {
                continue 'streams;
            }
        }
        // Full: the next drain starts after this query.
        thin.next_subscription = id + 1;
        break;
    }
    for id in ended {
        thin.subscriptions.remove(&id);
        if let Some(observe) = &thin.observer {
            observe(ThinRegistration::Remove(id));
        }
    }
    Some(frames)
}

/// `response` as the wire frames that carry it: one, or its
/// [`jazz::thin::ThinPart`]s when it is over a wire frame (a row holding a
/// value over 2 MiB); past [`jazz::thin::MAX_THIN_MESSAGE_BYTES`], an error
/// for its request in its place, and whether it was refused so. `None` as
/// for [`encode_response`].
fn encode_fitting(
    output: &tokio_mpsc::UnboundedSender<Outbound>,
    response: ThinResponse,
) -> Option<(Vec<Vec<u8>>, bool)> {
    let id = response.id;
    // A body already past the most one answer takes is refused before it is
    // encoded, which would copy it once more.
    let payload = match &response.body {
        ThinBody::Rows { rows, .. } | ThinBody::PastRows { rows, .. } => rows.len(),
        ThinBody::Event { delta, .. } => delta.len(),
        ThinBody::Snapshot { snapshot } => snapshot.len(),
        _ => 0,
    };
    let size = if payload > jazz::thin::MAX_THIN_MESSAGE_BYTES {
        payload
    } else {
        let frame = encode_response(output, response)?;
        match jazz::thin::thin_wire_frames(frame) {
            Ok(frames) => return Some((frames, false)),
            Err(size) => size,
        }
    };
    let refused = ThinResponse {
        id,
        body: ThinBody::Error {
            code: "TooLarge".to_owned(),
            message: format!(
                "this result is {size} bytes or more, over the {} a thin client takes in one \
                 answer: narrow or page the query, and read values that large another way \
                 (streaming them to a thin client is not supported yet)",
                jazz::thin::MAX_THIN_MESSAGE_BYTES
            ),
        },
    };
    encode_response(output, refused).map(|frame| (vec![frame], true))
}

/// `response` on the wire. On failure the session is told it closed, and
/// `None` is returned.
fn encode_response(
    output: &tokio_mpsc::UnboundedSender<Outbound>,
    response: ThinResponse,
) -> Option<Vec<u8>> {
    match encode_frame(&WireFrame::ThinResponse(response)) {
        Ok(frame) => Some(frame),
        Err(error) => {
            tracing::error!(%error, "encode thin response");
            let _ = output.send((
                Err(jazz::wire::WireError::new(
                    WireErrorCode::Internal,
                    WireRetry::Never,
                    format!("thin session closed: {error}"),
                )),
                0,
            ));
            None
        }
    }
}

/// A live query's event as a response body, and whether it ends the query.
fn event_body(event: SubscriptionEvent) -> (ThinBody, bool) {
    match event_chunk(event) {
        // A coalesced backlog reaches a thin client as a plain reset: the
        // thin wire carries no such flag yet.
        Ok(EventChunk::Delta {
            delta,
            reset,
            settled,
            tier,
            coalesced: _,
            // A thin client's server has no encryption hooks.
            unreadable: _,
        }) => (
            ThinBody::Event {
                delta,
                reset,
                settled,
                tier,
            },
            false,
        ),
        Ok(EventChunk::Closed) => (ThinBody::Closed, true),
        Ok(EventChunk::Rejected { detail, .. }) => (
            ThinBody::Error {
                code: "Rejected".to_owned(),
                message: detail,
            },
            true,
        ),
        Err(error) => (argument(format!("{error:?}")), true),
    }
}

/// The open transaction `transaction` names, if this session began it.
fn session_transaction<'a, C: jazz::storage::SqlConnection + Send>(
    thin: &'a mut ThinSession<C>,
    transaction: &str,
) -> Result<(OpenTransactionId, &'a mut ThinTransaction), ThinBody> {
    let id = open_transaction(transaction).map_err(host_error)?;
    match thin.transactions.get_mut(&id) {
        Some(open) => Ok((id, open)),
        None => Err(argument(format!(
            "transaction {transaction} is not open in this session"
        ))),
    }
}

fn open_subscription<C: jazz::storage::SqlConnection + Send>(
    db: &Db<C>,
    thin: &mut ThinSession<C>,
    id: u64,
    query: &[u8],
    options: &[u8],
    dormant: bool,
) -> Result<(), ThinBody> {
    if thin.subscriptions.contains_key(&id) {
        return Err(argument("a live query with this id is already open"));
    }
    let opts = read_opts(&options_json(options)?).map_err(host_error)?;
    let mut prepared = db.prepare_client_query(query).map_err(|e| error_body(&e))?;
    if let Some(claims) = &thin.claims {
        prepared = prepared.with_identity_claims(thin.identity, claims.clone());
    }
    let stream = if dormant {
        block_on(db.restore_subscription_for_identity(&prepared, opts, thin.identity))
    } else {
        block_on(db.subscribe_for_identity(&prepared, opts, thin.identity))
    }
    .map_err(|e| error_body(&e))?;
    thin.subscriptions.insert(id, stream);
    Ok(())
}

impl<C: jazz::storage::SqlConnection + Send> Owner<C> {
    pub(super) fn restore_thin(
        &mut self,
        session: ServerSession,
        version: Option<SchemaVersionId>,
        reads: Vec<ThinRequest>,
    ) -> Result<(), String> {
        let thin = self.thin.get_mut(&session).ok_or("unknown thin session")?;
        let Some(version) = version else {
            return if reads.is_empty() {
                Ok(())
            } else {
                Err("missing thin schema".into())
            };
        };
        let db = block_on(self.db.pinned_view(version, thin.bundle.as_ref()))
            .map_err(|e| e.to_string())?
            .ok_or("thin schema no longer deployed")?;
        thin.version = Some(version);
        for request in reads {
            let ThinOp::Subscribe { query, options } = request.op else {
                return Err("invalid saved thin subscription".into());
            };
            open_subscription(&db, thin, request.id, &query, &options, true)
                .map_err(|_| "cannot restore thin subscription")?;
        }
        Ok(())
    }
}

/// The answer to a request whose declared schema version was retired.
fn no_longer_deployed() -> ThinBody {
    ThinBody::Error {
        code: "SchemaNotDeployed".to_owned(),
        message: "the client's schema version is no longer deployed".to_owned(),
    }
}

#[cfg(feature = "native")]
impl<C: jazz::storage::SqlConnection + Send> Owner<C> {
    /// Hand `request` to a read worker, if there are any and it is a
    /// one-shot query outside a transaction on a session that declared its
    /// schema version. The worker reads the session's governed view as the
    /// store thread would, at a snapshot that holds every write committed
    /// so far, with the store's encryption stages as they are now.
    fn offload_thin(
        &self,
        session: ServerSession,
        request: &ThinRequest,
    ) -> Option<jazz::db::read_pool::ReadTicket<PooledAnswer>> {
        let reads = self.reads.as_ref()?;
        let ThinOp::Query {
            query,
            options,
            transaction: None,
        } = &request.op
        else {
            return None;
        };
        let thin = self.thin.get(&session)?;
        // Without one the store thread answers why.
        let version = thin.version?;
        if !reads.serving() {
            return None;
        }
        let bundle = thin.bundle;
        let scope = thin.claims.clone().map(|claims| (thin.identity, claims));
        let stages = self.db.encryption_stages();
        let defer = waits_for_chunks(&request.op);
        // A snapshot close can advance the authority's in-memory position
        // without a commit. Workers only see the persisted commit sequence.
        let opts = query_options(options).ok()?;
        use jazz::protocol::ReadViewSourceSpec;
        if opts.as_of.is_some()
            || matches!(
                opts.read_view.source,
                ReadViewSourceSpec::Snapshot { .. }
                    | ReadViewSourceSpec::BranchView {
                        base: Some(BranchViewBase::Snapshot { .. }),
                        ..
                    }
            )
        {
            return None;
        }
        let query = query.clone();
        Some(reads.pool.submit(move |db: &Db| {
            if let Some(stages) = stages {
                db.set_encryption_stages(stages);
            }
            let view = match block_on(db.pinned_view(version, bundle.as_ref())) {
                Ok(Some(view)) => view,
                Ok(None) => return (no_longer_deployed(), false),
                Err(error) => return (error_body(&error), false),
            };
            let view = if defer {
                view.deferring_chunk_fetches()
            } else {
                view
            };
            let mut missing = false;
            let body = thin_query(&view, scope, &query, opts, None, &mut missing)
                .unwrap_or_else(|body| body);
            (body, missing)
        }))
    }

    /// Shadow mode: answer `request`, which a worker answered `pooled`, on
    /// the store thread too, if nothing committed or changed a cache since
    /// it was handed over (`handed`: the store's seq and cache generation
    /// then), and fail if the answers differ.
    fn shadow_thin(
        &mut self,
        session: ServerSession,
        request: &ThinRequest,
        handed: (u64, u64),
        pooled: &ThinBody,
    ) {
        let now = self.reads.as_ref().map(|reads| reads.generation.started());
        if (self.db.seq_high_water(), now) != (handed.0, Some(handed.1)) {
            return;
        }
        let (Some(own), false) = self.serve_thin(session, request.id, &request.op) else {
            return;
        };
        if let Some(reads) = &self.reads {
            reads.shadowed(&own == pooled);
        }
        assert!(
            own == *pooled,
            "a read worker answered a thin query differently from the store thread: {pooled:?}, not {own:?}"
        );
    }

    /// Park `request`, which a worker is reading as `ticket`, at the front
    /// of the session's queue (it was next) or at its back (behind other
    /// queries workers are reading).
    fn park_reading(
        &mut self,
        session: ServerSession,
        request: ThinRequest,
        ingress: ThinIngress,
        ticket: jazz::db::read_pool::ReadTicket<PooledAnswer>,
        front: bool,
    ) {
        let shadow = self
            .reads
            .as_ref()
            .filter(|reads| reads.shadow)
            .map(|reads| (self.db.seq_high_water(), reads.generation.started()));
        let Some(thin) = self.thin.get_mut(&session) else {
            return;
        };
        let mut parked = Parked::waiting(request, ingress, u64::MAX);
        parked.reading = Some(ticket);
        parked.shadow = shadow;
        if front {
            thin.parked.push_front(parked);
        } else {
            thin.parked.push_back(parked);
        }
    }

    /// Answer the reads workers finished, in each session's order (a read
    /// behind an unfinished one waits for it), and run what waited behind
    /// them. A read the worker handed back (it would write, or it waits for
    /// offloaded nodes) runs on the store thread; so does one a worker
    /// could not take (it could not open its store: logged, counted, in
    /// `/health`), except in tests, which see the failure. Whether it ran
    /// anything on the store thread beyond answering.
    pub(super) fn collect_pooled_thin(&mut self) -> bool {
        let finished_front = |thin: &ThinSession<C>| {
            thin.parked
                .front()
                .and_then(|parked| parked.reading.as_ref())
                .is_some_and(|ticket| ticket.is_finished())
        };
        let ready: Vec<ServerSession> = self
            .thin
            .iter()
            .filter(|(_, thin)| finished_front(thin))
            .map(|(session, _)| *session)
            .collect();
        let mut ran = false;
        for session in ready {
            while let Some(thin) = self.thin.get_mut(&session) {
                if !finished_front(thin) {
                    break;
                }
                let Some(Parked {
                    request,
                    _ingress,
                    shadow,
                    reading: Some(ticket),
                    ..
                }) = thin.parked.pop_front()
                else {
                    break;
                };
                let outcome = ticket
                    .take()
                    .expect("a finished ticket has an outcome to take");
                // A read that waited for offloaded nodes has no answer to
                // check.
                if let (
                    Some(handed),
                    jazz::db::read_pool::ReadOutcome::Done {
                        value: (pooled, false),
                        ..
                    },
                ) = (shadow, &outcome)
                {
                    self.shadow_thin(session, &request, handed, pooled);
                }
                let answer = match outcome {
                    jazz::db::read_pool::ReadOutcome::Done {
                        value: (body, false),
                        ..
                    } => {
                        if let Some(reads) = &self.reads {
                            reads.answered();
                        }
                        Some(body)
                    }
                    jazz::db::read_pool::ReadOutcome::Done { .. }
                    | jazz::db::read_pool::ReadOutcome::NeedsWriter => None,
                    jazz::db::read_pool::ReadOutcome::Unavailable(error)
                        if self
                            .reads
                            .as_ref()
                            .is_none_or(|reads| reads.unavailable(&error)) =>
                    {
                        None
                    }
                    jazz::db::read_pool::ReadOutcome::Unavailable(error)
                    | jazz::db::read_pool::ReadOutcome::Failed(error) => Some(error_body(&error)),
                };
                match answer {
                    Some(body) => {
                        drop(_ingress);
                        self.answer_thin(session, request.id, body);
                    }
                    None => {
                        ran = true;
                        // Parked again, waiting for offloaded nodes: the
                        // ones behind it wait on.
                        if self.run_thin_request(session, request, _ingress, true) {
                            break;
                        }
                    }
                }
            }
            // What waited behind them (a write, a query not handed over):
            // run now rather than at the next tick, which this may not be.
            ran |= self
                .thin
                .get(&session)
                .is_some_and(|thin| thin.parked.front().is_some_and(|parked| !parked.reading()));
            self.run_parked(session);
        }
        ran
    }
}

fn query_options(options: &[u8]) -> Result<jazz::db::ReadOpts, ThinBody> {
    read_opts(&options_json(options)?).map_err(host_error)
}

/// Run a thin one-shot query (inside `open` if given) on `db` for `scope`'s
/// session, noting in `missing` that it waited for offloaded nodes. On the
/// store thread or on a read worker.
fn thin_query<C: jazz::storage::SqlConnection + Send>(
    db: &Db<C>,
    scope: Option<(AuthorSubject, BTreeMap<String, Value>)>,
    query: &[u8],
    opts: jazz::db::ReadOpts,
    open: Option<OpenTransactionId>,
    missing: &mut bool,
) -> Result<ThinBody, ThinBody> {
    // The authority holds everything a read can ask for: it never
    // waits.
    let read = block_on(db.all_serialized_query_answered(query, opts, open, scope, None));
    if let Err(error) = &read {
        *missing |= waits_on_nodes(error);
    }
    let (encoded, answered) = match read {
        Ok((SerializedReadResult::Rows(rows), _, answered)) => (
            binding_codec::encode_rows(&rows).map(|rows| (rows, false)),
            answered,
        ),
        Ok((SerializedReadResult::Relation(snapshot), _, answered)) => (
            binding_codec::encode_relation_snapshot(&snapshot).map(|rows| (rows, true)),
            answered,
        ),
        Err(error) => return Err(error_body(&error)),
    };
    Ok(match (encoded, answered) {
        // A read as of a past time names the position it was read at.
        (Ok((rows, relation)), Some(answered_at)) => ThinBody::PastRows {
            rows,
            relation,
            answered_at,
        },
        (Ok((rows, relation)), None) => ThinBody::Rows { rows, relation },
        (Err(error), _) => argument(format!("encode result: {error}")),
    })
}

/// One request against the session's governed view; `Ok(None)` when a live
/// query answers later.
fn serve_thin_op<C: jazz::storage::SqlConnection + Send>(
    db: &Db<C>,
    thin: &mut ThinSession<C>,
    id: u64,
    op: &ThinOp,
    missing: &mut bool,
) -> Result<Option<ThinBody>, ThinBody> {
    // Notes a result that waits for offloaded nodes.
    let mut noted = |result: Result<WriteHandle, Error>| {
        if let Err(error) = &result {
            *missing |= waits_on_nodes(error);
        }
        result
    };
    let identity = thin.identity;
    let scope = thin.claims.clone().map(|claims| (identity, claims));
    let session = writer(identity, thin.claims.as_ref());
    let body = match op {
        ThinOp::Schema { .. } | ThinOp::Unsubscribe { .. } | ThinOp::Subscribe { .. } => {
            unreachable!("served by the owner")
        }
        ThinOp::Query {
            query,
            options,
            transaction,
        } => {
            let open = match transaction {
                Some(transaction) => Some(session_transaction(thin, transaction)?.0),
                None => None,
            };
            thin_query(db, scope, query, query_options(options)?, open, missing)?
        }
        ThinOp::Insert {
            table,
            cells,
            options,
            transaction,
        } => {
            let cells = decode_cells(cells).map_err(host_error)?;
            let json = options_json(options)?;
            let key = write_key(&json)?;
            let mut options = insert_options(&json).map_err(host_error)?;
            as_session(&mut options.identity, &session)?;
            if key.is_some() && transaction.is_some() {
                return Err(argument(
                    "a writeKey names a standalone write, not a staged one",
                ));
            }
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    let row = *options.row_id.get_or_insert_with(|| db.next_row_id());
                    staged(
                        state,
                        row,
                        noted(block_on(db.tx_ref(open).insert(table, cells, options))),
                    )
                }
                None => {
                    let row = match (key, options.row_id) {
                        (Some(_), None) => {
                            return Err(argument("an insert with a writeKey names its rowId"));
                        }
                        (_, row) => row.unwrap_or_else(|| db.next_row_id()),
                    };
                    options.row_id = Some(row);
                    written_once(db, key, identity, row, &mut noted, async |db| {
                        db.insert(table, cells, options).await
                    })
                }
            }
        }
        ThinOp::Update {
            table,
            row,
            patch,
            options,
            transaction,
        } => {
            let row = RowUuid::from_bytes(*row);
            let patch = decode_cells(patch).map_err(host_error)?;
            let json = options_json(options)?;
            let key = write_key(&json)?;
            let mut options = update_options(&json).map_err(host_error)?;
            as_session(&mut options.identity, &session)?;
            if key.is_some() && transaction.is_some() {
                return Err(argument(
                    "a writeKey names a standalone write, not a staged one",
                ));
            }
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    staged(
                        state,
                        row,
                        noted(block_on(db.tx_ref(open).update(table, row, patch, options))),
                    )
                }
                None => written_once(db, key, identity, row, &mut noted, async |db| {
                    db.update(table, row, patch, options).await
                }),
            }
        }
        ThinOp::Upsert {
            table,
            row,
            cells,
            options,
            transaction,
        } => {
            let row = RowUuid::from_bytes(*row);
            let json = options_json(options)?;
            let key = write_key(&json)?;
            let mut options = upsert_options(&json).map_err(host_error)?;
            let cells = decode_cells(cells).map_err(host_error)?;
            as_session(&mut options.identity, &session)?;
            if key.is_some() && transaction.is_some() {
                return Err(argument(
                    "a writeKey names a standalone write, not a staged one",
                ));
            }
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    staged(
                        state,
                        row,
                        noted(block_on(db.tx_ref(open).upsert(table, row, cells, options))),
                    )
                }
                None => written_once(db, key, identity, row, &mut noted, async |db| {
                    db.upsert(table, row, cells, options).await
                }),
            }
        }
        ThinOp::Delete {
            table,
            row,
            options,
            transaction,
        } => {
            let row = RowUuid::from_bytes(*row);
            let json = options_json(options)?;
            let key = write_key(&json)?;
            let mut options = delete_options(&json).map_err(host_error)?;
            as_session(&mut options.identity, &session)?;
            if key.is_some() && transaction.is_some() {
                return Err(argument(
                    "a writeKey names a standalone write, not a staged one",
                ));
            }
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    staged(
                        state,
                        row,
                        noted(block_on(db.tx_ref(open).delete(table, row, options))),
                    )
                }
                None => written_once(db, key, identity, row, &mut noted, async |db| {
                    db.delete(table, row, options).await
                }),
            }
        }
        ThinOp::Restore {
            table,
            row,
            cells,
            options,
            transaction,
        } => {
            let row = RowUuid::from_bytes(*row);
            let cells = cells
                .as_ref()
                .map(|cells| decode_cells(cells))
                .transpose()
                .map_err(host_error)?;
            let json = options_json(options)?;
            let key = write_key(&json)?;
            let mut options = restore_options(&json).map_err(host_error)?;
            as_session(&mut options.identity, &session)?;
            if key.is_some() && transaction.is_some() {
                return Err(argument(
                    "a writeKey names a standalone write, not a staged one",
                ));
            }
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    staged(
                        state,
                        row,
                        noted(block_on(
                            db.tx_ref(open).restore(table, row, cells, options),
                        )),
                    )
                }
                None => written_once(db, key, identity, row, &mut noted, async |db| {
                    db.restore(table, row, cells, options).await
                }),
            }
        }
        ThinOp::UpdateLargeValues {
            table,
            row,
            patch,
            mutations,
            updated_at_ms,
            transaction,
        } => {
            let row = RowUuid::from_bytes(*row);
            let patch = decode_cells(patch).map_err(host_error)?;
            let mutations: Vec<LargeValueUpdate> =
                serde_json::from_slice(mutations).map_err(|error| {
                    argument(format!("invalid partial-value update descriptor: {error}"))
                })?;
            let options = UpdateOptions {
                identity: session.clone(),
                updated_at_ms: *updated_at_ms,
                ..UpdateOptions::default()
            };
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    staged(
                        state,
                        row,
                        noted(block_on(db.tx_ref(open).update_with_large_value_mutations(
                            table, row, patch, mutations, options,
                        ))),
                    )
                }
                None => written(noted(block_on(db.update_with_large_value_mutations(
                    table, row, patch, mutations, options,
                )))),
            }
        }
        ThinOp::UpdateLargeValuesWithOptions {
            table,
            row,
            patch,
            mutations,
            options,
            transaction,
        } => {
            let row = RowUuid::from_bytes(*row);
            let patch = decode_cells(patch).map_err(host_error)?;
            let mutations: Vec<LargeValueUpdate> =
                serde_json::from_slice(mutations).map_err(|error| {
                    argument(format!("invalid partial-value update descriptor: {error}"))
                })?;
            let json = options_json(options)?;
            let mut options = update_options(&json).map_err(host_error)?;
            as_session(&mut options.identity, &session)?;
            match transaction {
                Some(transaction) => {
                    let (open, state) = session_transaction(thin, transaction)?;
                    staged(
                        state,
                        row,
                        noted(block_on(db.tx_ref(open).update_with_large_value_mutations(
                            table, row, patch, mutations, options,
                        ))),
                    )
                }
                None => written(noted(block_on(db.update_with_large_value_mutations(
                    table, row, patch, mutations, options,
                )))),
            }
        }
        ThinOp::CloseSnapshot { .. }
            if thin.features & jazz::wire::FEATURE_EXACT_SNAPSHOTS == 0 =>
        {
            return Err(argument("exact snapshots were not negotiated"));
        }
        ThinOp::CloseSnapshot {
            at,
            transaction: None,
        } => {
            block_on(db.shard().close_snapshot(*at)).map_err(|e| error_body(&e))?;
            ThinBody::Ok
        }
        ThinOp::CloseSnapshot {
            at,
            transaction: Some(transaction),
        } => {
            let open = open_transaction(transaction).map_err(host_error)?;
            block_on(db.begin_serializable_at(open, *at)).map_err(|e| error_body(&e))?;
            thin.transactions.insert(
                open,
                ThinTransaction {
                    serializable: true,
                    refused: None,
                },
            );
            ThinBody::Ok
        }
        ThinOp::Begin { transaction, kind } => {
            let open = open_transaction(transaction).map_err(host_error)?;
            let kind = TransactionKind::parse(kind).map_err(host_error)?;
            let serializable = matches!(kind, TransactionKind::Serializable);
            let begun = if serializable {
                block_on(db.begin_serializable(open))
            } else {
                block_on(db.begin_mergeable(open))
            };
            match begun {
                Ok(()) => {
                    thin.transactions.insert(
                        open,
                        ThinTransaction {
                            serializable,
                            refused: None,
                        },
                    );
                    ThinBody::Ok
                }
                Err(error) => error_body(&error),
            }
        }
        ThinOp::Commit { transaction } => {
            let open = session_transaction(thin, transaction)?.0;
            let state = thin.transactions.remove(&open).expect("checked above");
            if let Some(error) = state.refused {
                let _ = db.abandon_transaction_handle(open);
                return Err(error_body(&error));
            }
            let receipt = if state.serializable {
                block_on(db.commit_serializable_handle(open))
            } else {
                block_on(db.commit_mergeable_handle(open))
            };
            match receipt {
                Ok(receipt) => ThinBody::Written {
                    row: [0; 16],
                    seq: receipt.0,
                },
                Err(error) => error_body(&error),
            }
        }
        ThinOp::Rollback { transaction } => {
            let open = session_transaction(thin, transaction)?.0;
            thin.transactions.remove(&open);
            match db.abandon_transaction_handle(open) {
                Ok(()) => ThinBody::Ok,
                Err(error) => error_body(&error),
            }
        }
        ThinOp::CaptureSnapshot => match block_on(db.capture_snapshot()) {
            Ok(snapshot) => ThinBody::Snapshot {
                snapshot: snapshot.to_persisted().into_bytes(),
            },
            Err(error) => error_body(&error),
        },
        ThinOp::BeginStream {
            table,
            row,
            cells,
            column,
            mutation,
            options,
            transaction,
        } => {
            if thin.streams.contains_key(&id) {
                return Err(argument("an upload with this id is already open"));
            }
            let transaction = match transaction {
                Some(transaction) => Some(session_transaction(thin, transaction)?.0),
                None => None,
            };
            let mutation = streaming_mutation(mutation)?;
            let (updated_at_ms, head, base) = stream_options(&options_json(options)?)?;
            let cells = decode_cells(cells).map_err(host_error)?;
            match db.begin_streaming_value_upload(table, &cells, column) {
                Ok(upload) => {
                    thin.streams.insert(
                        id,
                        ThinStream {
                            upload,
                            mutation,
                            table: table.clone(),
                            row: RowUuid::from_bytes(*row),
                            cells,
                            column: column.clone(),
                            updated_at_ms,
                            head,
                            base,
                            transaction,
                        },
                    );
                    ThinBody::Ok
                }
                Err(error) => error_body(&error),
            }
        }
        ThinOp::StreamChunk { stream, chunk } => {
            let Some(open) = thin.streams.get_mut(stream) else {
                return Err(argument("no upload with this id is open"));
            };
            match block_on(db.push_streaming_value_upload(&mut open.upload, chunk)) {
                Ok(()) => ThinBody::Ok,
                Err(error) => {
                    // A failed push ends the upload.
                    let open = thin.streams.remove(stream).expect("checked above");
                    let _ = block_on(db.abort_streaming_value_upload(open.upload));
                    error_body(&error)
                }
            }
        }
        ThinOp::FinishStream { stream } => {
            let Some(open) = thin.streams.remove(stream) else {
                return Err(argument("no upload with this id is open"));
            };
            if let Some(transaction) = open.transaction {
                let Some(state) = thin.transactions.get_mut(&transaction) else {
                    return Err(argument("the upload's transaction is no longer open"));
                };
                let write = block_on(db.tx_ref(transaction).finish_streaming_value_upload(
                    open.upload,
                    open.mutation,
                    &open.table,
                    open.row,
                    open.cells,
                    &open.column,
                    session.clone(),
                    open.updated_at_ms,
                    open.head,
                    open.base,
                ));
                return Ok(Some(staged(state, open.row, write)));
            }
            written(block_on(db.finish_streaming_value_upload(
                open.upload,
                open.mutation,
                &open.table,
                open.row,
                open.cells,
                &open.column,
                session.clone(),
                open.updated_at_ms,
                open.head,
                open.base,
            )))
        }
        ThinOp::AbortStream { stream } => {
            let Some(open) = thin.streams.remove(stream) else {
                return Err(argument("no upload with this id is open"));
            };
            match block_on(db.abort_streaming_value_upload(open.upload)) {
                Ok(()) => ThinBody::Ok,
                Err(error) => error_body(&error),
            }
        }
    };
    Ok(Some(body))
}

#[cfg(test)]
mod write_key_tests {
    use super::*;

    fn key(node: &str) -> Result<Option<jazz::tx::TxId>, ThinBody> {
        write_key(&serde_json::json!({ "writeKey": { "node": node, "seq": 3 } }))
    }

    #[test]
    fn a_write_key_names_its_node_as_32_hex_digits() {
        let id = key("00112233445566778899aabbccddeeFF").unwrap().unwrap();
        assert_eq!(
            id.node.as_bytes(),
            &[
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ]
        );
        assert_eq!(id.time.0, 3);
    }

    #[test]
    fn a_malformed_write_key_is_refused_not_sliced() {
        // 32 bytes with a multibyte character at an odd offset: slicing the
        // text by byte pairs would panic.
        let multibyte = format!("a{}b", "é".repeat(15));
        assert_eq!(multibyte.len(), 32);
        for node in [
            multibyte.as_str(),
            "+f+f+f+f+f+f+f+f+f+f+f+f+f+f+f+f",
            "0011223344556677889900aabbccddeeff",
            "0011223344556677889900aabbccddz",
            "",
        ] {
            assert!(key(node).is_err(), "{node:?}");
        }
    }
}

#[cfg(test)]
mod error_body_tests {
    use super::*;

    #[test]
    fn a_core_error_carries_its_stable_snake_case_code() {
        let body = error_body(&Error::new(ErrorCode::TransactionConflict, "lost a race"));
        assert!(
            matches!(&body, ThinBody::Error { code, message }
                if code == "transaction_conflict" && message == "lost a race"),
            "{body:?}"
        );
    }
}
