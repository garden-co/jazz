//! The private store an app supplies from JavaScript.
//!
//! The runtime awaits its store; the store is JavaScript, which Rust cannot
//! call and wait for in the middle of a tick. So each store call becomes a
//! request in a queue that JavaScript drains (`takeStoreRequests`), runs
//! against the app's store, and answers (`replyStore`); the runtime's future
//! is polled again by the host and finds its answer. Bytes travel as base64,
//! numbers that may exceed 2^53 as decimal text.
//!
//! A host can instead pass bytes beside the texts, which spares a large
//! document the base64 and JSON round trip. It takes the requests with
//! [`JsStore::take_requests_with_bytes`]: a request that carries bytes names
//! their field in `"attached"` and leaves the field out of its text. It
//! answers with [`JsStore::reply_with_bytes`]: in the answer's text, bytes
//! may be a number, the index of a byte array given beside it. Base64 text
//! is accepted in either form, so the host chooses per request and answer.
//!
//! A host that can answer on the spot (a native app, a foreign-language
//! callback) gives the store a [`Handler`] instead ([`JsStore::served_by`]):
//! the same request texts and answers, with no queue to drain. A Rust app
//! can use [`DeadlineStore`] to pass typed calls straight to its store.
//!
//! Request and answer texts carry key bytes (`protect`'s secret,
//! `unprotect`'s answer, the device's saved documents). What Rust holds of
//! them is wiped once used: the texts it writes and reads, and the JSON
//! values they come from or go to. A handler that takes a request text owns
//! it and wipes it ([`serve`] does); what crosses into JavaScript cannot be.
//!
//! The optional loadAllV1 bridge encoding reuses base64 bytes and decimal
//! revisions. An openScope request offers it with `"loadAll":"v1"`; hosts
//! without the operation still answer with the original decimal string.
//! A host opting in answers with `{"incarnation":"…","loadAll":"v1"}`.
//! Only after acknowledgement does Rust send loadAllV1 with scope and
//! incarnation. The answer is an array of `{doc, bytes, revision}` records.
//! This changes no stored document formats and keeps old hosts and bindings
//! on the original request and answer shapes for list and load.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;
use web_time::Instant;

use crate::store::ScopeDocuments;
use crate::{PrivateStore, StoreError, Stored};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures::future::LocalBoxFuture;
use jazz_e2ee::Zeroizing;
use serde_json::{Value, json};
use zeroize::Zeroize;

/// How long a store call may wait for its answer (JavaScript's, or a
/// [`Handler`]'s).
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

/// Answers a request text on the spot: `ok` and the JSON payload, or the
/// error text, as [`JsStore::reply`] takes them. An answer that has not come
/// by the deadline fails the call; one that is synchronous cannot be cut
/// short, so a handler that never returns blocks its thread.
pub type Handler = Rc<dyn Fn(String) -> LocalBoxFuture<'static, (bool, String)>>;

/// A store call waiting for JavaScript: its JSON fields, and the bytes it
/// carries, if any, kept apart until the host takes them as text or beside it.
pub struct Request {
    id: u64,
    args: Value,
    attached: Option<Attached>,
}

/// The bytes of a request, and the field that holds them.
struct Attached {
    field: &'static str,
    bytes: Zeroizing<Vec<u8>>,
}

impl Request {
    /// The request as one JSON text, its bytes in base64.
    fn into_text(mut self) -> String {
        if let Some(Attached { field, bytes }) = &self.attached {
            self.args[*field] = json!(STANDARD.encode(&**bytes));
        }
        text_of(&self.args)
    }

    /// The request's JSON text, and its bytes beside it.
    fn into_parts(mut self) -> (String, Option<Zeroizing<Vec<u8>>>) {
        let bytes = self.attached.take().map(|Attached { field, bytes }| {
            self.args["attached"] = json!(field);
            bytes
        });
        (text_of(&self.args), bytes)
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        wipe(&mut self.args);
    }
}

/// An answer's JSON value and the byte arrays given beside it.
struct Answer {
    value: Value,
    attached: Vec<Option<Zeroizing<Vec<u8>>>>,
}

impl Answer {
    /// The bytes at `value`: base64 text, or the index of a byte array
    /// given beside the answer. Each byte array is taken once.
    fn bytes(&mut self, value: impl FnOnce(&Value) -> &Value) -> Result<Vec<u8>, StoreError> {
        let value = value(&self.value);
        if let Some(index) = value.as_u64() {
            return usize::try_from(index)
                .ok()
                .and_then(|index| self.attached.get_mut(index))
                .and_then(Option::take)
                .map(|mut bytes| std::mem::take(&mut *bytes))
                .ok_or_else(damaged);
        }
        bytes_of(value)
    }

    /// Fails when a byte array given beside the answer was never taken: the
    /// host passed bytes its text does not refer to, so the answer is not
    /// the one the store meant.
    fn all_taken(&self) -> Result<(), StoreError> {
        if self.attached.iter().any(Option::is_some) {
            return Err(StoreError::Failed(
                "the store answered with bytes its answer does not refer to".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        wipe(&mut self.value);
    }
}

pub enum StoreWake {
    Request,
    EncryptionState,
    Deadline(Option<Duration>),
}

impl StoreWake {
    pub fn urgency(&self) -> String {
        match self {
            Self::Request => "immediate".to_owned(),
            Self::EncryptionState => "encryption-state".to_owned(),
            Self::Deadline(Some(delay)) => format!("after:{}", delay.as_millis() + 1),
            Self::Deadline(None) => "cancel".to_owned(),
        }
    }
}

type StoreScheduler = Box<dyn Fn(StoreWake)>;
/// A [`StoreScheduler`] the store can clone out of its cell before calling it.
type SharedStoreScheduler = Rc<dyn Fn(StoreWake)>;

#[derive(Default)]
pub struct JsStore {
    next: Cell<u64>,
    queue: RefCell<VecDeque<Request>>,
    /// The requests issued and not yet answered, refused or abandoned: only
    /// these accept an answer.
    outstanding: RefCell<HashSet<u64>>,
    replies: RefCell<HashMap<u64, Result<Answer, StoreError>>>,
    /// An answer came in since [`JsStore::take_answered`] was last asked.
    answered: Cell<bool>,
    /// Overrides [`ANSWER_TIMEOUT`] (tests).
    timeout: Cell<Option<Duration>>,
    /// Called when a request is queued, so the host polls the queue soon.
    /// Shared so a call can release the borrow first: the host may call back.
    wake: RefCell<Option<Rc<dyn Fn()>>>,
    store_wake: RefCell<Option<SharedStoreScheduler>>,
    background_deadline: Cell<Option<Instant>>,
    operation_deadlines: RefCell<BTreeMap<Instant, usize>>,
    announced_deadline: Cell<Option<Instant>>,
    clock_checked: Cell<Option<Instant>>,
    /// Answers requests instead of the queue (see [`JsStore::served_by`]).
    handler: Option<Handler>,
    /// Whether the host acknowledged the optional scope read in openScope.
    load_all_v1: Cell<bool>,
}

impl JsStore {
    /// A store whose requests `handler` answers where they are made: nothing
    /// is queued and nothing waits for a host turn.
    pub fn served_by(handler: Handler) -> Self {
        Self {
            handler: Some(handler),
            ..Self::default()
        }
    }

    pub fn set_wake(&self, wake: Box<dyn Fn()>) {
        *self.wake.borrow_mut() = Some(Rc::from(wake));
    }

    pub fn set_store_wake(&self, wake: Option<StoreScheduler>) {
        self.store_wake.replace(wake.map(Rc::from));
        self.announced_deadline.set(None);
        self.refresh_deadline();
    }

    pub(super) fn notify_store(&self, event: StoreWake) {
        // Not borrowed during the call: the host may set or clear its wake.
        let wake = self.store_wake.borrow().clone();
        if let Some(wake) = wake {
            wake(event);
        }
    }

    pub fn next_deadline_after(&self, now: Instant) -> Option<Instant> {
        self.background_deadline
            .get()
            .filter(|at| *at > now)
            .into_iter()
            .chain(
                self.operation_deadlines
                    .borrow()
                    .range((std::ops::Bound::Excluded(now), std::ops::Bound::Unbounded))
                    .next()
                    .map(|(at, _)| *at),
            )
            .min()
    }

    fn earliest_deadline(&self) -> Option<Instant> {
        let operation = self.operation_deadlines.borrow().keys().next().copied();
        self.background_deadline
            .get()
            .into_iter()
            .chain(operation)
            .min()
    }

    pub(super) fn announced_deadline(&self) -> Option<Instant> {
        self.announced_deadline.get()
    }

    pub fn check_clock(&self) {
        self.clock_checked.set(Some(Instant::now()));
    }

    pub fn refresh_deadline(&self) {
        self.refresh_deadline_after_poll(None);
    }

    pub(super) fn refresh_deadline_after_poll(&self, before_poll: Option<Instant>) {
        // Before the host's first drive nothing has polled a deadline, so one
        // that has already passed is still owed a wake: announce it as due now.
        let at = match self.clock_checked.get() {
            Some(checked) => self.next_deadline_after(checked),
            None => self.earliest_deadline(),
        };
        // The host may have consumed its one-shot timer before the deadline.
        if self.announced_deadline.replace(at) != at || (at.is_some() && at == before_poll) {
            self.notify_store(StoreWake::Deadline(
                at.map(|at| at.saturating_duration_since(Instant::now())),
            ));
        }
    }

    pub fn set_background_deadline(&self, at: Option<Instant>) {
        self.background_deadline.set(at);
        self.refresh_deadline();
    }

    pub fn operation_deadline(&self, at: Instant) -> impl Drop + '_ {
        struct Deadline<'a>(&'a JsStore, Instant);
        impl Drop for Deadline<'_> {
            fn drop(&mut self) {
                let mut deadlines = self.0.operation_deadlines.borrow_mut();
                let count = deadlines.get_mut(&self.1).expect("registered deadline");
                *count -= 1;
                if *count == 0 {
                    deadlines.remove(&self.1);
                }
                drop(deadlines);
                self.0.refresh_deadline();
            }
        }
        *self.operation_deadlines.borrow_mut().entry(at).or_default() += 1;
        self.refresh_deadline();
        Deadline(self, at)
    }

    /// Asks the host to tick now (the same call as when a request is queued).
    pub fn request_wake(&self) {
        // Not borrowed during the call: the host may set its wake again.
        let wake = self.wake.borrow().clone();
        if let Some(wake) = wake {
            wake();
        }
    }

    /// Whether a request is issued and its answer not yet taken: the
    /// runtime waits for JavaScript, so a host must stay awake to answer.
    pub fn awaiting_answers(&self) -> bool {
        !self.outstanding.borrow().is_empty()
    }

    /// The requests queued since the last call, as JSON texts
    /// `{ "id", "op", ... }`.
    pub fn take_requests(&self) -> Vec<String> {
        self.queue
            .borrow_mut()
            .drain(..)
            .map(Request::into_text)
            .collect()
    }

    /// The requests queued since the last call, each a JSON text and the
    /// bytes it carries beside it (see the module description).
    pub fn take_requests_with_bytes(&self) -> Vec<(String, Option<Zeroizing<Vec<u8>>>)> {
        self.queue
            .borrow_mut()
            .drain(..)
            .map(Request::into_parts)
            .collect()
    }

    /// JavaScript's answer: `ok` with a JSON payload, or an error whose text
    /// is `conflict`, `wiped` or a message. An answer to a request that is
    /// not outstanding (never issued, answered, timed out or abandoned) is
    /// refused and dropped: it returns `false`.
    pub fn reply(&self, id: u64, ok: bool, payload: &str) -> bool {
        self.reply_with_bytes(id, ok, payload, Vec::new())
    }

    /// [`Self::reply`], with byte arrays beside the payload: a number in
    /// the payload where bytes belong is an index into `attached`.
    pub fn reply_with_bytes(
        &self,
        id: u64,
        ok: bool,
        payload: &str,
        attached: Vec<Zeroizing<Vec<u8>>>,
    ) -> bool {
        if !self.outstanding.borrow().contains(&id) {
            return false;
        }
        let answer = decode(ok, payload).map(|value| Answer {
            value,
            attached: attached.into_iter().map(Some).collect(),
        });
        self.replies.borrow_mut().insert(id, answer);
        self.answered.set(true);
        true
    }

    /// Whether the host answered a request since the last call.
    pub(super) fn take_answered(&self) -> bool {
        self.answered.take()
    }

    #[cfg(test)]
    pub fn set_timeout(&self, timeout: Duration) {
        self.timeout.set(Some(timeout));
    }

    /// Queues the request and waits for its answer. Every caller awaits one
    /// request before its next step, so a call that is dropped (cancelled)
    /// while its request is still queued never began that step's effect:
    /// the request is removed and never reaches JavaScript. One already
    /// sent may have taken effect; its late answer is refused.
    async fn call(&self, op: &str, args: Value) -> Result<Value, StoreError> {
        let mut answer = self.call_with(op, args, None).await?;
        answer.all_taken()?;
        Ok(std::mem::take(&mut answer.value))
    }

    /// [`Self::call`], with the bytes of field `attached.0`, which the host
    /// takes as base64 in the text or beside it, and the bytes it answered
    /// beside its text.
    async fn call_with(
        &self,
        op: &str,
        mut args: Value,
        attached: Option<(&'static str, &[u8])>,
    ) -> Result<Answer, StoreError> {
        struct Abandon<'a>(&'a JsStore, u64);
        impl Drop for Abandon<'_> {
            fn drop(&mut self) {
                self.0
                    .queue
                    .borrow_mut()
                    .retain(|request| request.id != self.1);
                self.0.outstanding.borrow_mut().remove(&self.1);
                self.0.replies.borrow_mut().remove(&self.1);
            }
        }
        if let Some(handler) = &self.handler {
            args["op"] = json!(op);
            if let Some((field, bytes)) = attached {
                args[field] = json!(STANDARD.encode(bytes));
            }
            return with_deadline(op, self.timeout.get().unwrap_or(ANSWER_TIMEOUT), async {
                let text = text_of(&args);
                wipe(&mut args);
                let (ok, mut payload) = handler(text).await;
                let result = decode(ok, &payload);
                payload.zeroize();
                result.map(|value| Answer {
                    value,
                    attached: Vec::new(),
                })
            })
            .await;
        }
        let id = self.next.get() + 1;
        self.next.set(id);
        args["id"] = json!(id.to_string());
        args["op"] = json!(op);
        self.outstanding.borrow_mut().insert(id);
        self.queue.borrow_mut().push_back(Request {
            id,
            args,
            attached: attached.map(|(field, bytes)| Attached {
                field,
                bytes: Zeroizing::new(bytes.to_vec()),
            }),
        });
        let _abandon = Abandon(self, id);
        let deadline = Instant::now() + self.timeout.get().unwrap_or(ANSWER_TIMEOUT);
        let _timer = self.operation_deadline(deadline);
        self.notify_store(StoreWake::Request);
        self.request_wake();
        std::future::poll_fn(|_| match self.replies.borrow_mut().remove(&id) {
            Some(result) => Poll::Ready(result),
            None if Instant::now() >= deadline => Poll::Ready(Err(late(op))),
            None => Poll::Pending,
        })
        .await
    }
}

fn late(op: &str) -> StoreError {
    StoreError::Failed(format!("the private store did not answer `{op}` in time"))
}

/// Wake even if the store never wakes its task. Dropping the timer entry
/// takes the waker out of the timer when the call finishes or is cancelled.
/// Synchronous work within a store call cannot be interrupted.
async fn with_deadline<T>(
    op: &str,
    timeout: Duration,
    answer: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    let deadline = Instant::now() + timeout;
    let mut answer = std::pin::pin!(answer);
    let mut timed: Option<(Waker, Timed)> = None;
    std::future::poll_fn(|context| {
        if let Poll::Ready(result) = answer.as_mut().poll(context) {
            return Poll::Ready(result);
        }
        if Instant::now() >= deadline {
            return Poll::Ready(Err(late(op)));
        }
        if timed
            .as_ref()
            .is_none_or(|(waker, _)| !waker.will_wake(context.waker()))
        {
            timed = None;
            match wake_at(deadline, context.waker().clone()) {
                Some(entry) => timed = Some((context.waker().clone(), entry)),
                None => context.waker().wake_by_ref(),
            }
        }
        Poll::Pending
    })
    .await
}

/// Applies the store-call deadline to a Rust store's typed calls.
pub struct DeadlineStore {
    store: Rc<dyn PrivateStore>,
    timeout: Duration,
}

impl DeadlineStore {
    pub fn new(store: Rc<dyn PrivateStore>) -> Self {
        Self {
            store,
            timeout: ANSWER_TIMEOUT,
        }
    }

    async fn call<T>(
        &self,
        op: &str,
        answer: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        with_deadline(op, self.timeout, async {
            answer.await.map_err(|error| match error {
                // Preserve the error text previously returned through the callback.
                StoreError::Failed(_) => StoreError::Failed(error.to_string()),
                other => other,
            })
        })
        .await
    }
}

impl PrivateStore for DeadlineStore {
    fn load<'a>(
        &'a self,
        scope: &'a str,
        doc: &'a str,
    ) -> LocalBoxFuture<'a, Result<Option<Stored>, StoreError>> {
        Box::pin(self.call("load", async { self.store.load(scope, doc).await }))
    }

    fn load_all<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
    ) -> Option<LocalBoxFuture<'a, Result<ScopeDocuments, StoreError>>> {
        self.store
            .load_all(scope, incarnation)
            .map(|read| Box::pin(self.call("loadAllV1", read)) as _)
    }

    fn open_scope<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(self.call("openScope", async { self.store.open_scope(scope).await }))
    }

    fn save<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
        doc: &'a str,
        bytes: &'a [u8],
        expected: Option<u64>,
    ) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(self.call("save", async move {
            self.store
                .save(scope, incarnation, doc, bytes, expected)
                .await
        }))
    }

    fn list<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<Vec<String>, StoreError>> {
        Box::pin(self.call("list", async { self.store.list(scope).await }))
    }

    fn delete<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<(), StoreError>> {
        Box::pin(self.call("delete", async { self.store.delete(scope).await }))
    }

    fn protect<'a>(&'a self, secret: &'a [u8]) -> LocalBoxFuture<'a, Result<Vec<u8>, StoreError>> {
        Box::pin(self.call("protect", async { self.store.protect(secret).await }))
    }

    fn unprotect<'a>(
        &'a self,
        blob: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<Zeroizing<Vec<u8>>, StoreError>> {
        Box::pin(self.call("unprotect", async { self.store.unprotect(blob).await }))
    }
}

/// A call's entry in the deadline thread (see [`wake_at`]): dropping it
/// takes the call's waker out at once, so a call that finished long before
/// its deadline holds nothing there.
#[cfg_attr(all(target_arch = "wasm32", target_os = "unknown"), allow(dead_code))]
struct Timed {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    id: u64,
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    timer: std::sync::mpsc::Sender<TimerMessage>,
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
enum TimerMessage {
    Wake(u64, Instant, Waker),
    Forget(u64),
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
impl Drop for Timed {
    fn drop(&mut self) {
        let _ = self.timer.send(TimerMessage::Forget(self.id));
    }
}

/// Has `waker` woken at `deadline` by the one thread that keeps the
/// deadlines of every store call waiting on a handler, until the returned
/// entry is dropped. `None` when there is no such thread (a browser, or a
/// thread that could not be started): the caller then wakes itself, as it
/// must to meet its deadline.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn wake_at(deadline: Instant, waker: Waker) -> Option<Timed> {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc::{RecvTimeoutError, Sender, channel};
    static TIMER: OnceLock<Option<Sender<TimerMessage>>> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let timer = TIMER.get_or_init(|| {
        let (sender, receiver) = channel::<TimerMessage>();
        std::thread::Builder::new()
            .name("jazz-store-deadlines".to_owned())
            .spawn(move || {
                let mut due: HashMap<u64, (Instant, Waker)> = HashMap::new();
                loop {
                    let now = Instant::now();
                    due.retain(|_, (at, waker)| {
                        let passed = *at <= now;
                        if passed {
                            waker.wake_by_ref();
                        }
                        !passed
                    });
                    let next = due.values().map(|(at, _)| *at).min();
                    let received = match next {
                        Some(at) => receiver.recv_timeout(at.saturating_duration_since(now)),
                        None => receiver.recv().map_err(|_| RecvTimeoutError::Disconnected),
                    };
                    match received {
                        Ok(TimerMessage::Wake(id, at, waker)) => {
                            due.insert(id, (at, waker));
                        }
                        Ok(TimerMessage::Forget(id)) => {
                            due.remove(&id);
                        }
                        Err(RecvTimeoutError::Timeout) => {}
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                }
            })
            .ok()
            .map(|_| sender)
    });
    let timer = timer.as_ref()?;
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    timer.send(TimerMessage::Wake(id, deadline, waker)).ok()?;
    Some(Timed {
        id,
        timer: timer.clone(),
    })
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
fn wake_at(_deadline: Instant, _waker: Waker) -> Option<Timed> {
    None
}

/// `value` as JSON text, written into a buffer of its exact size so that
/// no partial copy of it is left behind by a growing buffer.
fn text_of(value: &Value) -> String {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).expect("a JSON value always serializes");
    let mut text = Vec::with_capacity(count.0);
    serde_json::to_writer(&mut text, value).expect("a JSON value always serializes");
    String::from_utf8(text).expect("JSON text is UTF-8")
}

/// Wipe every text in `value`: the base64 of key bytes a request or an
/// answer carried.
fn wipe(value: &mut Value) {
    match value {
        Value::String(text) => text.zeroize(),
        Value::Array(items) => items.iter_mut().for_each(wipe),
        Value::Object(fields) => fields.values_mut().for_each(wipe),
        _ => {}
    }
}

/// A host's answer as the store call's result: `ok` with a JSON payload, or
/// an error text (`conflict`, `wiped`, or a message).
fn decode(ok: bool, payload: &str) -> Result<Value, StoreError> {
    if ok {
        serde_json::from_str(payload).map_err(|error| StoreError::Failed(error.to_string()))
    } else {
        Err(match payload {
            "conflict" => StoreError::Conflict,
            "wiped" => StoreError::Wiped,
            other => StoreError::Failed(other.to_owned()),
        })
    }
}

fn bytes_of(value: &Value) -> Result<Vec<u8>, StoreError> {
    let text = value
        .as_str()
        .ok_or_else(|| StoreError::Failed("the store answered without bytes".to_owned()))?;
    STANDARD.decode(text).map_err(|_| damaged())
}

fn damaged() -> StoreError {
    StoreError::Failed("the store answered with damaged bytes".to_owned())
}

fn number_of(value: &Value) -> Result<u64, StoreError> {
    value
        .as_str()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| StoreError::Failed("the store answered without a number".to_owned()))
}

impl PrivateStore for JsStore {
    fn load<'a>(
        &'a self,
        scope: &'a str,
        doc: &'a str,
    ) -> LocalBoxFuture<'a, Result<Option<Stored>, StoreError>> {
        Box::pin(async move {
            let mut answer = self
                .call_with("load", json!({ "scope": scope, "doc": doc }), None)
                .await?;
            if answer.value.is_null() {
                answer.all_taken()?;
                return Ok(None);
            }
            let stored = Stored {
                bytes: answer.bytes(|value| &value["bytes"])?,
                revision: number_of(&answer.value["revision"])?,
            };
            answer.all_taken()?;
            Ok(Some(stored))
        })
    }

    fn load_all<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
    ) -> Option<LocalBoxFuture<'a, Result<ScopeDocuments, StoreError>>> {
        if !self.load_all_v1.get() {
            return None;
        }
        Some(Box::pin(async move {
            let mut answer = self
                .call_with(
                    "loadAllV1",
                    json!({ "scope": scope, "incarnation": incarnation.to_string() }),
                    None,
                )
                .await?;
            let count = answer
                .value
                .as_array()
                .ok_or_else(|| StoreError::Failed("the store answered without a list".to_owned()))?
                .len();
            let documents = (0..count)
                .map(|at| {
                    let entry = &answer.value[at];
                    let name = entry["doc"].as_str().ok_or_else(|| {
                        StoreError::Failed("the store listed a name that is not text".to_owned())
                    })?;
                    let name = name.to_owned();
                    let revision = number_of(&entry["revision"])?;
                    let bytes = answer.bytes(|value| &value[at]["bytes"])?;
                    Ok((name, Stored { bytes, revision }))
                })
                .collect::<Result<ScopeDocuments, StoreError>>()?;
            answer.all_taken()?;
            Ok(documents)
        }))
    }

    fn open_scope<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            let answer = self
                .call("openScope", json!({ "scope": scope, "loadAll": "v1" }))
                .await?;
            let supported = answer["loadAll"].as_str() == Some("v1");
            let incarnation = number_of(if supported {
                &answer["incarnation"]
            } else {
                &answer
            })?;
            self.load_all_v1.set(supported);
            Ok(incarnation)
        })
    }

    fn save<'a>(
        &'a self,
        scope: &'a str,
        incarnation: u64,
        doc: &'a str,
        bytes: &'a [u8],
        expected: Option<u64>,
    ) -> LocalBoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            let args = json!({
                "scope": scope,
                "incarnation": incarnation.to_string(),
                "doc": doc,
                "expected": expected.map(|revision| revision.to_string()),
            });
            let answer = self.call_with("save", args, Some(("bytes", bytes))).await?;
            answer.all_taken()?;
            number_of(&answer.value)
        })
    }

    fn list<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<Vec<String>, StoreError>> {
        Box::pin(async move {
            let answer = self.call("list", json!({ "scope": scope })).await?;
            answer
                .as_array()
                .ok_or_else(|| StoreError::Failed("the store answered without a list".to_owned()))?
                .iter()
                .map(|name| {
                    name.as_str().map(str::to_owned).ok_or_else(|| {
                        StoreError::Failed("the store listed a name that is not text".to_owned())
                    })
                })
                .collect()
        })
    }

    fn delete<'a>(&'a self, scope: &'a str) -> LocalBoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            self.call("delete", json!({ "scope": scope })).await?;
            Ok(())
        })
    }

    fn protect<'a>(&'a self, secret: &'a [u8]) -> LocalBoxFuture<'a, Result<Vec<u8>, StoreError>> {
        Box::pin(async move {
            let mut answer = self
                .call_with("protect", json!({}), Some(("secret", secret)))
                .await?;
            let protected = answer.bytes(|value| value)?;
            answer.all_taken()?;
            Ok(protected)
        })
    }

    fn unprotect<'a>(
        &'a self,
        blob: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<Zeroizing<Vec<u8>>, StoreError>> {
        Box::pin(async move {
            let mut answer = self
                .call_with("unprotect", json!({}), Some(("blob", blob)))
                .await?;
            let secret = Zeroizing::new(answer.bytes(|value| value)?);
            answer.all_taken()?;
            Ok(secret)
        })
    }
}

/// A [`Handler`] that runs each request against a Rust store, for a host
/// whose app supplies a [`PrivateStore`] directly.
pub fn serve(store: Rc<dyn PrivateStore>) -> Handler {
    Rc::new(move |mut text: String| {
        let store = Rc::clone(&store);
        Box::pin(async move {
            let result = run(&*store, &text).await;
            text.zeroize();
            match result {
                Ok(mut value) => {
                    let answer = text_of(&value);
                    wipe(&mut value);
                    (true, answer)
                }
                Err(StoreError::Conflict) => (false, "conflict".to_owned()),
                Err(StoreError::Wiped) => (false, "wiped".to_owned()),
                Err(error) => (false, error.to_string()),
            }
        })
    })
}

async fn run(store: &dyn PrivateStore, text: &str) -> Result<Value, StoreError> {
    let bad = |what: &str| StoreError::Failed(format!("a store request {what}"));
    let mut request: Value = serde_json::from_str(text).map_err(|_| bad("is not JSON"))?;
    let answer = answer(store, &request).await;
    wipe(&mut request);
    answer
}

async fn answer(store: &dyn PrivateStore, request: &Value) -> Result<Value, StoreError> {
    let bad = |what: &str| StoreError::Failed(format!("a store request {what}"));
    let text_of = |name: &str| -> Result<&str, StoreError> {
        request[name].as_str().ok_or_else(|| bad("lacks a field"))
    };
    let number = |name: &str| -> Result<u64, StoreError> { number_of(&request[name]) };
    let bytes = |name: &str| -> Result<Zeroizing<Vec<u8>>, StoreError> {
        bytes_of(&request[name]).map(Zeroizing::new)
    };
    Ok(match request["op"].as_str() {
        Some("openScope") => json!(store.open_scope(text_of("scope")?).await?.to_string()),
        Some("load") => match store.load(text_of("scope")?, text_of("doc")?).await? {
            None => Value::Null,
            Some(found) => json!({
                "bytes": STANDARD.encode(&*Zeroizing::new(found.bytes)),
                "revision": found.revision.to_string(),
            }),
        },
        Some("save") => {
            let expected = match request["expected"].as_str() {
                None => None,
                Some(_) => Some(number("expected")?),
            };
            let revision = store
                .save(
                    text_of("scope")?,
                    number("incarnation")?,
                    text_of("doc")?,
                    &bytes("bytes")?,
                    expected,
                )
                .await?;
            json!(revision.to_string())
        }
        Some("list") => json!(store.list(text_of("scope")?).await?),
        Some("delete") => {
            store.delete(text_of("scope")?).await?;
            Value::Null
        }
        Some("protect") => json!(STANDARD.encode(store.protect(&bytes("secret")?).await?)),
        Some("unprotect") => {
            json!(STANDARD.encode(&*store.unprotect(&bytes("blob")?).await?))
        }
        _ => return Err(bad("names an unknown operation")),
    })
}

// Lower-level than the usual black-box tests, because the bridge's queue and
// its refusal of stray answers are only observable by playing JavaScript's
// side by hand; the TypeScript suite runs the same bridge end to end.
#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::task::{Context, Waker};

    fn poll<T>(future: &mut std::pin::Pin<Box<dyn Future<Output = T> + '_>>) -> Poll<T> {
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
    }

    fn id_of(text: &str) -> u64 {
        let request: Value = serde_json::from_str(text).unwrap();
        request["id"].as_str().unwrap().parse().unwrap()
    }

    /// Alice's host offers a bulk read only after acknowledging version 1.
    /// Exercise the wire bytes directly to pin compatibility with older hosts.
    #[test]
    fn scope_read_bridge_encoding_v1() {
        let store = JsStore::default();
        let mut opening = store.open_scope("s");
        assert!(poll(&mut opening).is_pending());
        assert_eq!(
            store.take_requests(),
            [r#"{"id":"1","loadAll":"v1","op":"openScope","scope":"s"}"#]
        );
        assert!(store.reply(1, true, r#""9007199254740993""#));
        assert_eq!(poll(&mut opening), Poll::Ready(Ok(9007199254740993)));
        assert!(store.load_all("s", 9007199254740993).is_none());

        let mut opening = store.open_scope("s");
        assert!(poll(&mut opening).is_pending());
        assert_eq!(
            store.take_requests(),
            [r#"{"id":"2","loadAll":"v1","op":"openScope","scope":"s"}"#]
        );
        assert!(store.reply(
            2,
            true,
            r#"{"incarnation":"9007199254740993","loadAll":"v1"}"#
        ));
        assert_eq!(poll(&mut opening), Poll::Ready(Ok(9007199254740993)));
        let mut loading = store.load_all("s", 9007199254740993).unwrap();
        assert!(poll(&mut loading).is_pending());
        assert_eq!(
            store.take_requests(),
            [r#"{"id":"3","incarnation":"9007199254740993","op":"loadAllV1","scope":"s"}"#]
        );
        assert!(store.reply(
            3,
            true,
            r#"[{"doc":"floor","bytes":"AID/","revision":"9007199254740993"}]"#
        ));
        assert_eq!(
            poll(&mut loading),
            Poll::Ready(Ok(vec![(
                "floor".to_owned(),
                Stored {
                    bytes: vec![0, 128, 255],
                    revision: 9007199254740993
                }
            )]))
        );
    }

    /// A host that takes bytes beside the texts gets a save's document as
    /// bytes, its field named in `attached` and absent from the text; a
    /// host that takes texts only gets the same request with base64.
    #[test]
    fn a_request_carries_its_bytes_beside_its_text_when_taken_so() {
        let store = JsStore::default();
        let document = vec![0, 128, 255];
        let mut saving = store.save("s", 9007199254740993, "held-x", &document, Some(4));
        assert!(poll(&mut saving).is_pending());
        let taken = store.take_requests_with_bytes();
        assert_eq!(taken.len(), 1);
        assert_eq!(
            taken[0].0,
            r#"{"attached":"bytes","doc":"held-x","expected":"4","id":"1","incarnation":"9007199254740993","op":"save","scope":"s"}"#
        );
        assert_eq!(taken[0].1.as_deref(), Some(&document));
        assert!(store.reply_with_bytes(1, true, r#""5""#, Vec::new()));
        assert_eq!(poll(&mut saving), Poll::Ready(Ok(5)));

        let mut saving = store.save("s", 7, "held-x", &document, None);
        assert!(poll(&mut saving).is_pending());
        assert_eq!(
            store.take_requests(),
            [
                r#"{"bytes":"AID/","doc":"held-x","expected":null,"id":"2","incarnation":"7","op":"save","scope":"s"}"#
            ]
        );
        let mut protecting = store.protect(b"secret");
        assert!(poll(&mut protecting).is_pending());
        let taken = store.take_requests_with_bytes();
        assert_eq!(
            taken[0].0,
            r#"{"attached":"secret","id":"3","op":"protect"}"#
        );
        assert_eq!(
            taken[0].1.as_deref().map(Vec::as_slice),
            Some(&b"secret"[..])
        );
        let mut unprotecting = store.unprotect(b"blob");
        assert!(poll(&mut unprotecting).is_pending());
        assert_eq!(
            store.take_requests(),
            [r#"{"blob":"YmxvYg==","id":"4","op":"unprotect"}"#]
        );
    }

    /// An answer's bytes may be indices into the arrays beside it, or
    /// base64 as before, in any mix; an index that names no array, or one
    /// already taken, is damaged bytes and fails the call.
    #[test]
    fn an_answer_reads_its_bytes_from_beside_its_text() {
        let beside = |arrays: &[&[u8]]| {
            arrays
                .iter()
                .map(|bytes| Zeroizing::new(bytes.to_vec()))
                .collect::<Vec<_>>()
        };
        let store = JsStore::default();
        let mut opening = store.open_scope("s");
        assert!(poll(&mut opening).is_pending());
        store.take_requests_with_bytes();
        assert!(store.reply(1, true, r#"{"incarnation":"3","loadAll":"v1"}"#));
        assert_eq!(poll(&mut opening), Poll::Ready(Ok(3)));

        let mut loading = store.load("s", "device");
        assert!(poll(&mut loading).is_pending());
        store.take_requests_with_bytes();
        assert!(store.reply_with_bytes(
            2,
            true,
            r#"{"bytes":0,"revision":"9007199254740993"}"#,
            beside(&[&[1, 2, 3]])
        ));
        assert_eq!(
            poll(&mut loading),
            Poll::Ready(Ok(Some(Stored {
                bytes: vec![1, 2, 3],
                revision: 9007199254740993
            })))
        );

        let mut loading = store.load_all("s", 3).unwrap();
        assert!(poll(&mut loading).is_pending());
        store.take_requests_with_bytes();
        assert!(store.reply_with_bytes(
            3,
            true,
            r#"[{"doc":"a","bytes":1,"revision":"1"},{"doc":"b","bytes":"AID/","revision":"2"},{"doc":"c","bytes":0,"revision":"3"}]"#,
            beside(&[b"c", b""])
        ));
        let stored = |bytes: &[u8], revision| Stored {
            bytes: bytes.to_vec(),
            revision,
        };
        assert_eq!(
            poll(&mut loading),
            Poll::Ready(Ok(vec![
                ("a".to_owned(), stored(b"", 1)),
                ("b".to_owned(), stored(&[0, 128, 255], 2)),
                ("c".to_owned(), stored(b"c", 3)),
            ]))
        );

        let mut unprotecting = store.unprotect(b"blob");
        assert!(poll(&mut unprotecting).is_pending());
        store.take_requests_with_bytes();
        assert!(store.reply_with_bytes(4, true, "0", beside(&[b"secret"])));
        assert!(matches!(
            poll(&mut unprotecting),
            Poll::Ready(Ok(secret)) if &secret[..] == b"secret"
        ));

        for (id, payload, arrays) in [
            (5, r#"{"bytes":1,"revision":"1"}"#, beside(&[b"x"])),
            (6, r#"{"bytes":-1,"revision":"1"}"#, beside(&[b"x"])),
            (7, r#"{"bytes":0.5,"revision":"1"}"#, beside(&[b"x"])),
        ] {
            let mut loading = store.load("s", "device");
            assert!(poll(&mut loading).is_pending());
            store.take_requests_with_bytes();
            assert!(store.reply_with_bytes(id, true, payload, arrays));
            assert!(
                matches!(poll(&mut loading), Poll::Ready(Err(StoreError::Failed(_)))),
                "{payload}"
            );
        }
        let mut loading = store.load_all("s", 3).unwrap();
        assert!(poll(&mut loading).is_pending());
        store.take_requests_with_bytes();
        assert!(store.reply_with_bytes(
            8,
            true,
            r#"[{"doc":"a","bytes":0,"revision":"1"},{"doc":"b","bytes":0,"revision":"2"}]"#,
            beside(&[b"once"])
        ));
        assert!(matches!(
            poll(&mut loading),
            Poll::Ready(Err(StoreError::Failed(_)))
        ));
    }

    /// Contract: an answer that passes a byte array beside its text that the
    /// text never refers to fails the call, as a missing, out-of-range or
    /// reused index does, whatever the operation.
    #[test]
    fn an_answer_with_bytes_it_does_not_refer_to_fails_the_call() {
        let beside = |arrays: &[&[u8]]| {
            arrays
                .iter()
                .map(|bytes| Zeroizing::new(bytes.to_vec()))
                .collect::<Vec<_>>()
        };
        let failed = |result: Poll<Result<(), StoreError>>| matches!(result, Poll::Ready(Err(StoreError::Failed(message))) if message.contains("does not refer to"));
        let store = JsStore::default();
        let mut opening = store.open_scope("s");
        assert!(poll(&mut opening).is_pending());
        store.take_requests_with_bytes();
        assert!(store.reply(1, true, r#"{"incarnation":"3","loadAll":"v1"}"#));
        assert_eq!(poll(&mut opening), Poll::Ready(Ok(3)));

        let mut id = 1;
        let mut answer = |payload: &str, arrays: &[&[u8]]| {
            id += 1;
            store.take_requests_with_bytes();
            assert!(store.reply_with_bytes(id, true, payload, beside(arrays)));
        };

        let mut loading = store.load("s", "device");
        assert!(poll(&mut loading).is_pending());
        answer(r#"{"bytes":0,"revision":"1"}"#, &[b"a", b"extra"]);
        assert!(failed(poll(&mut loading).map(|result| result.map(drop))));

        let mut loading = store.load("s", "device");
        assert!(poll(&mut loading).is_pending());
        answer("null", &[b"extra"]);
        assert!(failed(poll(&mut loading).map(|result| result.map(drop))));

        let mut loading = store.load_all("s", 3).unwrap();
        assert!(poll(&mut loading).is_pending());
        answer(
            r#"[{"doc":"a","bytes":"AA==","revision":"1"}]"#,
            &[b"extra"],
        );
        assert!(failed(poll(&mut loading).map(|result| result.map(drop))));

        let mut saving = store.save("s", 3, "device", b"doc", None);
        assert!(poll(&mut saving).is_pending());
        answer(r#""2""#, &[b"extra"]);
        assert!(failed(poll(&mut saving).map(|result| result.map(drop))));

        let mut listing = store.list("s");
        assert!(poll(&mut listing).is_pending());
        answer(r#"["a"]"#, &[b"extra"]);
        assert!(failed(poll(&mut listing).map(|result| result.map(drop))));

        let mut protecting = store.protect(b"secret");
        assert!(poll(&mut protecting).is_pending());
        answer("0", &[b"blob", b"extra"]);
        assert!(failed(poll(&mut protecting).map(|result| result.map(drop))));

        let mut unprotecting = store.unprotect(b"blob");
        assert!(poll(&mut unprotecting).is_pending());
        answer(r#""c2VjcmV0""#, &[b"extra"]);
        assert!(failed(
            poll(&mut unprotecting).map(|result| result.map(drop))
        ));

        // Every byte array referred to, in any order, is accepted.
        let mut loading = store.load_all("s", 3).unwrap();
        assert!(poll(&mut loading).is_pending());
        answer(
            r#"[{"doc":"a","bytes":1,"revision":"1"},{"doc":"b","bytes":0,"revision":"2"}]"#,
            &[b"b", b"a"],
        );
        assert!(matches!(poll(&mut loading), Poll::Ready(Ok(documents)) if documents.len() == 2));
    }

    /// Contract: a deadline that has already passed when it is registered,
    /// before the host's first drive, is announced as due now. Leaving it
    /// out would leave the host no timer, so the timeout would fire late.
    #[test]
    fn an_elapsed_deadline_is_announced_before_the_first_drive() {
        let store = JsStore::default();
        let announced = Rc::new(RefCell::new(Vec::new()));
        let seen = Rc::clone(&announced);
        store.set_store_wake(Some(Box::new(move |wake| {
            if let StoreWake::Deadline(delay) = wake {
                seen.borrow_mut().push(delay);
            }
        })));
        announced.borrow_mut().clear();
        let _deadline = store.operation_deadline(Instant::now() - Duration::from_millis(5));
        assert_eq!(*announced.borrow(), vec![Some(Duration::ZERO)]);
    }

    /// Contract: the host may call back into the store from its wake
    /// callbacks, for instance to stop listening, without a borrow panic.
    #[test]
    fn a_host_may_call_back_from_its_wake_callbacks() {
        let store = Rc::new(JsStore::default());
        let weak = Rc::downgrade(&store);
        let stops = Rc::new(Cell::new(0));
        let count = Rc::clone(&stops);
        store.set_store_wake(Some(Box::new(move |wake| {
            if matches!(wake, StoreWake::Deadline(Some(_))) {
                count.set(count.get() + 1);
                weak.upgrade().unwrap().set_store_wake(None);
            }
        })));
        let _deadline = store.operation_deadline(Instant::now() + Duration::from_secs(60));
        assert_eq!(stops.get(), 1);

        let weak = Rc::downgrade(&store);
        let wakes = Rc::new(Cell::new(0));
        let count = Rc::clone(&wakes);
        store.set_wake(Box::new(move || {
            count.set(count.get() + 1);
            weak.upgrade().unwrap().set_wake(Box::new(|| {}));
        }));
        store.request_wake();
        store.request_wake();
        assert_eq!(wakes.get(), 1);
    }

    /// Contract: an answer is accepted only for a request that was issued and
    /// is waiting. One for an id not yet issued is refused and must not
    /// answer the request that later gets that id; one for an answered
    /// request is refused too.
    #[test]
    fn only_an_outstanding_request_accepts_an_answer() {
        let store = JsStore::default();
        // Early answer for the id the next request will get.
        assert!(!store.reply(1, true, "\"early\""));
        let mut first: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(store.call("openScope", json!({ "scope": "s" })));
        assert!(poll(&mut first).is_pending());
        let sent = store.take_requests();
        assert_eq!(sent.len(), 1);
        assert!(
            poll(&mut first).is_pending(),
            "the early answer was dropped"
        );
        assert!(store.reply(id_of(&sent[0]), true, "\"7\""));
        assert_eq!(poll(&mut first), Poll::Ready(Ok(json!("7"))));
        assert!(
            !store.reply(id_of(&sent[0]), true, "\"8\""),
            "answered once"
        );
        assert!(!store.reply(99, true, "null"), "never issued");
    }

    /// Contract: a store that never answers fails that call with a store
    /// error and blocks nothing else; its late answer is refused.
    #[test]
    fn a_silent_store_fails_the_call_in_time() {
        let store = JsStore::default();
        store.set_timeout(Duration::from_millis(20));
        let mut silent: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(store.call("load", json!({ "scope": "s", "doc": "d" })));
        assert!(poll(&mut silent).is_pending());
        let sent = store.take_requests();
        let mut other: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(store.call("list", json!({ "scope": "s" })));
        assert!(poll(&mut other).is_pending());
        let other_sent = store.take_requests();
        assert!(store.reply(id_of(&other_sent[0]), true, "[]"));
        assert_eq!(poll(&mut other), Poll::Ready(Ok(json!([]))));
        std::thread::sleep(Duration::from_millis(40));
        assert!(matches!(
            poll(&mut silent),
            Poll::Ready(Err(StoreError::Failed(_)))
        ));
        assert!(
            !store.reply(id_of(&sent[0]), true, "null"),
            "late answer refused"
        );
    }

    /// Contract: a handler that never answers fails the call at the same
    /// deadline, even under an executor that polls only when woken and a
    /// handler that never wakes it.
    #[test]
    fn a_silent_handler_fails_the_call_in_time() {
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let store = JsStore::served_by(Rc::new(|_| Box::pin(std::future::pending())));
            store.set_timeout(Duration::from_millis(20));
            let result = futures::executor::block_on(
                store.call("load", json!({ "scope": "s", "doc": "d" })),
            );
            let _ = done.send(result);
        });
        let result = outcome
            .recv_timeout(Duration::from_secs(5))
            .expect("the call ends at its deadline");
        assert!(
            matches!(&result, Err(StoreError::Failed(message)) if message.contains("did not answer")),
            "{result:?}"
        );
    }

    /// A native call that never wakes still reaches the store-call deadline.
    /// The bridge queue stands in for a pending future so the test can
    /// also observe that the deadline drops the in-flight store operation.
    #[test]
    fn a_silent_native_store_fails_the_call_in_time() {
        let (done, outcome) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let silent = Rc::new(JsStore::default());
            let store = DeadlineStore {
                store: silent.clone(),
                timeout: Duration::from_millis(20),
            };
            let result = futures::executor::block_on(store.load("device", "doc"));
            done.send((result, silent.take_requests().is_empty())).ok();
        });
        let (result, cancelled) = outcome
            .recv_timeout(Duration::from_secs(5))
            .expect("the native call ends at its deadline");
        assert_eq!(result, Err(late("load")));
        assert!(cancelled);
    }

    /// A Rust app's save borrows the original bytes through the deadline
    /// adapter. Only this layer can tell whether the store got a copy.
    #[test]
    fn a_native_store_save_borrows_the_original_bytes() {
        let bytes = [1, 2, 3];
        let original = bytes.as_ptr();
        let inner = crate::testing::StoreWithSaveHook::new(
            crate::MemoryStore::new(),
            move |_, _, borrowed, _| {
                assert_eq!(borrowed.as_ptr(), original);
                Box::pin(async { Ok(()) })
            },
        );
        let store = DeadlineStore::new(Rc::new(inner));
        let scope = futures::executor::block_on(store.open_scope("device")).unwrap();
        futures::executor::block_on(store.save("device", scope, "doc", &bytes, None)).unwrap();
    }

    /// Contract: a call answered before its deadline leaves nothing with the
    /// deadline thread: the waker it handed over is dropped when the call
    /// ends, not kept until the deadline (30 seconds by default).
    ///
    /// Lower-level than a black-box test: the waker the thread holds is only
    /// observable by counting its references.
    #[test]
    fn an_answered_call_leaves_no_waker_with_the_deadline_thread() {
        struct Counted;
        // Not `Waker::noop()`: the test counts this waker's references.
        #[allow(clippy::manual_noop_waker)]
        impl std::task::Wake for Counted {
            fn wake(self: std::sync::Arc<Self>) {}
        }
        let counted = std::sync::Arc::new(Counted);
        let waker = Waker::from(std::sync::Arc::clone(&counted));
        let answered = Rc::new(Cell::new(false));
        let gate = Rc::clone(&answered);
        let store = JsStore::served_by(Rc::new(move |_| {
            let gate = Rc::clone(&gate);
            Box::pin(std::future::poll_fn(move |_| {
                if gate.get() {
                    Poll::Ready((true, "null".to_owned()))
                } else {
                    Poll::Pending
                }
            }))
        }));
        let mut call: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(store.call("load", json!({ "scope": "s", "doc": "d" })));
        let mut context = Context::from_waker(&waker);
        assert!(call.as_mut().poll(&mut context).is_pending());
        // The deadline thread holds a clone of the waker while the call waits.
        let held = std::sync::Arc::strong_count(&counted);
        assert!(held > 2, "the timer holds the waker: {held}");
        answered.set(true);
        assert_eq!(
            call.as_mut().poll(&mut context),
            Poll::Ready(Ok(Value::Null))
        );
        drop(call);
        let started = Instant::now();
        while std::sync::Arc::strong_count(&counted) > 2 {
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "the deadline thread still holds the answered call's waker"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// Contract: a call waiting on a slow asynchronous handler is polled
    /// when the handler wakes it, not in a loop: its thread does not spin
    /// while the store works.
    ///
    /// ```text
    /// call ──► handler: pending (answers in 200 ms, then wakes the call)
    /// block_on polls: once at the start, once when woken ──► the answer
    /// ```
    #[test]
    fn a_slow_handler_does_not_spin_its_thread() {
        struct Slow {
            polls: Rc<Cell<usize>>,
            answered: std::sync::Arc<std::sync::atomic::AtomicBool>,
            started: bool,
        }
        impl Future for Slow {
            type Output = (bool, String);
            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                context: &mut std::task::Context<'_>,
            ) -> Poll<Self::Output> {
                self.polls.set(self.polls.get() + 1);
                if self.answered.load(std::sync::atomic::Ordering::SeqCst) {
                    return Poll::Ready((true, "null".to_owned()));
                }
                if !self.started {
                    self.started = true;
                    let answered = std::sync::Arc::clone(&self.answered);
                    let waker = context.waker().clone();
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(200));
                        answered.store(true, std::sync::atomic::Ordering::SeqCst);
                        waker.wake();
                    });
                }
                Poll::Pending
            }
        }
        let polls = Rc::new(Cell::new(0));
        let counted = Rc::clone(&polls);
        let store = JsStore::served_by(Rc::new(move |_| {
            Box::pin(Slow {
                polls: Rc::clone(&counted),
                answered: Default::default(),
                started: false,
            })
        }));
        let result =
            futures::executor::block_on(store.call("load", json!({ "scope": "s", "doc": "d" })));
        assert_eq!(result, Ok(Value::Null));
        assert!(polls.get() <= 3, "polled {} times", polls.get());
    }

    /// Contract: a call dropped while its request is still queued never
    /// reaches JavaScript (its step had not begun); one already sent is
    /// left to JavaScript and its late answer is refused.
    #[test]
    fn a_cancelled_call_withdraws_a_request_not_yet_sent() {
        let store = JsStore::default();
        let mut queued: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(store.call("delete", json!({ "scope": "s" })));
        assert!(poll(&mut queued).is_pending());
        drop(queued);
        assert!(store.take_requests().is_empty(), "the delete never ran");

        let mut sent: std::pin::Pin<Box<dyn Future<Output = _>>> =
            Box::pin(store.call("delete", json!({ "scope": "s" })));
        assert!(poll(&mut sent).is_pending());
        let taken = store.take_requests();
        drop(sent);
        assert!(!store.reply(id_of(&taken[0]), true, "null"));
    }

    /// Contract: a store served on the spot behaves as the store it wraps:
    /// what one call saves the next loads, a stale save conflicts, and a
    /// request that is not one is refused, not answered with a guess.
    #[test]
    fn a_served_store_is_the_store_it_wraps() {
        fn block<T>(future: impl Future<Output = T>) -> T {
            jazz::db::block_on(future)
        }
        let store = JsStore::served_by(serve(Rc::new(crate::MemoryStore::new())));
        let scope = block(store.open_scope("device")).unwrap();
        assert_eq!(block(store.load("device", "doc")).unwrap(), None);
        let first = block(store.save("device", scope, "doc", b"one", None)).unwrap();
        let found = block(store.load("device", "doc")).unwrap().unwrap();
        assert_eq!((found.bytes, found.revision), (b"one".to_vec(), first));
        assert!(matches!(
            block(store.save("device", scope, "doc", b"two", None)),
            Err(StoreError::Conflict)
        ));
        assert_eq!(block(store.list("device")).unwrap(), vec!["doc".to_owned()]);
        let handler = serve(Rc::new(crate::MemoryStore::new()));
        let (ok, _) = block(handler("{\"op\":\"nothing\"}".to_owned()));
        assert!(!ok);
        let (ok, _) = block(handler("not json".to_owned()));
        assert!(!ok);
    }
}
