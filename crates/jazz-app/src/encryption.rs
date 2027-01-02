//! End-to-end encryption for a Rust app: what a device app and a backend
//! open an app that declares encryption with (`E2EE_PROTOCOL.md` §1.4, §4;
//! core hooks note H9, H10).
//!
//! - A **device** (an end user's client, [`crate::Config::user`]) opens with
//!   the runtime's hooks, built from the app's own declarations over a
//!   private store the app supplies ([`EncryptionConfig`]), and runs the
//!   shared host loop between the client's ticks.
//! - A **backend** ([`crate::Config::backend`], or a backend client) is never
//!   an encryption participant: it opens with keyless hooks, no store, no
//!   account. Encrypted writes are refused, encrypted cells are unreadable,
//!   plain data is normal.
//!
//! The runtime's futures live on the client's thread. [`Encryption`] is the
//! `Send` handle that reaches them with calls (the host's own JSON
//! operations, the same ones the Node and browser bindings make).

use std::time::Duration;

use jazz::tools::deployment::artifact::encryption::is_equality_token_column;
use serde_json::Value;

use crate::error::{Error, Result};
use crate::handle::Jazz;

/// What a device app supplies for end-to-end encryption: its private store
/// (where this device keeps its keys, protected at rest) and the
/// environment its cells belong to.
///
/// The store is the app's own: the library ships none. The platform's key
/// store is the natural home (Keychain on Apple, Android Keystore, an OS
/// key store elsewhere), for the secret that protects the files the store
/// keeps.
#[cfg(feature = "e2ee-client")]
#[derive(Clone)]
pub struct EncryptionConfig {
    pub(crate) environment: String,
    pub(crate) store: StoreSource,
    pub(crate) add_creator_as_member: bool,
}

#[cfg(feature = "e2ee-client")]
#[derive(Clone)]
pub(crate) enum StoreSource {
    /// A Rust store, made on the client's thread.
    Native(
        std::sync::Arc<dyn Fn() -> std::rc::Rc<dyn jazz_e2ee_client::PrivateStore> + Send + Sync>,
    ),
    /// A foreign store: each request as JSON text (the bridge's own
    /// contract: `{ "op", ... }`, bytes as base64, numbers as decimal text)
    /// answered with `ok` and a JSON payload, or the error text (`conflict`,
    /// `wiped`, or a message). It runs on the client's thread and blocks it
    /// while it works: the store-call deadline cannot cut it short, so a
    /// callback that never returns blocks the client thread for good,
    /// closing included.
    Calls(std::sync::Arc<dyn Fn(String) -> (bool, String) + Send + Sync>),
}

#[cfg(feature = "e2ee-client")]
impl EncryptionConfig {
    /// A Rust private store. `make` runs on the client's thread, once.
    pub fn store(
        make: impl Fn() -> std::rc::Rc<dyn jazz_e2ee_client::PrivateStore> + Send + Sync + 'static,
    ) -> Self {
        Self {
            environment: "dev".to_owned(),
            store: StoreSource::Native(std::sync::Arc::new(make)),
            add_creator_as_member: true,
        }
    }

    /// A private store of a foreign language, answered request by request.
    /// See the [store callback contract](jazz_e2ee_client::host::bridge).
    /// `call` runs synchronously on the client's thread: one that never
    /// returns blocks that thread, closing included, as no deadline can
    /// interrupt it.
    pub fn store_calls(call: impl Fn(String) -> (bool, String) + Send + Sync + 'static) -> Self {
        Self {
            environment: "dev".to_owned(),
            store: StoreSource::Calls(std::sync::Arc::new(call)),
            add_creator_as_member: true,
        }
    }

    /// The environment every cell's domain names (default `dev`): the
    /// same for every client of one deployment.
    pub fn environment(mut self, environment: impl Into<String>) -> Self {
        self.environment = environment.into();
        self
    }

    /// Whether to add the signed-in creator to new spaces (on by default).
    pub fn add_creator_as_member(mut self, enabled: bool) -> Self {
        self.add_creator_as_member = enabled;
        self
    }
}

#[cfg(feature = "e2ee-client")]
impl std::fmt::Debug for EncryptionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionConfig")
            .field("environment", &self.environment)
            .finish_non_exhaustive()
    }
}

/// How a client takes part in end-to-end encryption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Participation {
    /// The app declares none.
    No,
    /// A backend: relays and serves, holds no keys.
    #[cfg_attr(not(feature = "e2ee-client"), allow(dead_code))]
    Keyless,
    /// A device: holds keys.
    Device,
}

/// The message of a refusal to open an encrypted app without what it needs.
pub(crate) const NEEDS_DEVICE: &str = "this app declares end-to-end encryption: open it as an end user with \
     Config::encryption (a private store this app supplies, see EncryptionConfig), or as the \
     app's backend, which holds no keys";

pub(crate) use plan::Plan;
#[cfg(feature = "unstable-endpoint")]
pub(crate) use plan::keyless;

#[cfg(not(feature = "e2ee-client"))]
mod plan {
    use jazz::tools::public_schema::E2eeDeclarations;

    use super::*;

    /// With the `e2ee-client` feature off a client cannot open an
    /// encrypted app: it has no hooks.
    pub(crate) struct Plan;

    impl Plan {
        pub(crate) fn new(
            _declarations: Option<jazz::tools::public_schema::E2eeDeclarations>,
            _config: &crate::Config,
        ) -> Self {
            Plan
        }
        pub(crate) fn participation(&self, _backend: bool) -> Participation {
            Participation::No
        }
        pub(crate) fn declarations(&self) -> Option<std::sync::Arc<E2eeDeclarations>> {
            None
        }
        pub(crate) fn keyless(&self) -> Option<jazz::tools::ClientEncryption> {
            None
        }
        pub(crate) async fn device(
            &self,
            _account: crate::AccountId,
            _secret: Option<&crate::DeviceKey>,
        ) -> Result<Option<jazz::tools::ClientEncryption>> {
            Ok(None)
        }
    }

    /// With the feature off every operation is refused.
    pub(super) fn answers_regardless(_op: &str) -> bool {
        false
    }

    /// With the feature off there are no keyless hooks.
    #[cfg_attr(not(feature = "unstable-endpoint"), allow(dead_code))]
    pub(crate) fn keyless(
        _declarations: Option<E2eeDeclarations>,
    ) -> Option<jazz::tools::ClientEncryption> {
        None
    }
}

#[cfg(feature = "e2ee-client")]
mod plan {
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::Arc;

    use jazz::tools::public_schema::E2eeDeclarations;
    use jazz::tools::{ClientEncryption, EncryptionRuntime};
    use jazz_e2ee_client::PrivateStore;
    use jazz_e2ee_client::host::bridge::{DeadlineStore, JsStore};
    use jazz_e2ee_client::host::runtime as host;

    use super::*;

    thread_local! {
        /// The runtime of the client on this thread.
        static DEVICE: RefCell<Option<Rc<host::Encryption>>> = const { RefCell::new(None) };
        /// Told after each tick of the client on this thread: what calls
        /// waiting on the runtime wait for (see `polled`).
        static TICKED: Rc<tokio::sync::Notify> = Rc::new(tokio::sync::Notify::new());
    }

    /// What the client needs to open an app that declares encryption.
    pub(crate) struct Plan {
        declarations: Option<E2eeDeclarations>,
        config: Option<EncryptionConfig>,
    }

    impl Plan {
        pub(crate) fn new(declarations: Option<E2eeDeclarations>, config: &crate::Config) -> Self {
            Self {
                declarations,
                config: config.encryption.clone(),
            }
        }

        pub(crate) fn declarations(&self) -> Option<Arc<E2eeDeclarations>> {
            self.declarations.clone().map(Arc::new)
        }

        pub(crate) fn participation(&self, backend: bool) -> Participation {
            match (&self.declarations, backend) {
                (None, _) => Participation::No,
                (Some(_), true) => Participation::Keyless,
                (Some(_), false) => Participation::Device,
            }
        }

        /// A backend's keyless hooks.
        pub(crate) fn keyless(&self) -> Option<ClientEncryption> {
            keyless(self.declarations.clone())
        }

        /// A device's runtime for `account`, over the app's store.
        pub(crate) async fn device(
            &self,
            account: crate::AccountId,
            secret: Option<&crate::DeviceKey>,
        ) -> Result<Option<ClientEncryption>> {
            let Some(declarations) = &self.declarations else {
                return Ok(None);
            };
            let Some(config) = &self.config else {
                return Err(Error::App(NEEDS_DEVICE.to_owned()));
            };
            let store: Rc<dyn PrivateStore> = match &config.store {
                StoreSource::Native(make) => Rc::new(DeadlineStore::new(make())),
                StoreSource::Calls(call) => {
                    let call = Arc::clone(call);
                    Rc::new(JsStore::served_by(Rc::new(move |text| {
                        let answer = call(text);
                        Box::pin(async move { answer })
                    })))
                }
            };
            // The secret goes straight into a `RecoverySecret`, which
            // zeroizes it when dropped: no hexadecimal or other copy.
            let device_account_secret = secret
                .map(|key| jazz_e2ee_client::host::RecoverySecret::from_bytes(key.to_bytes()));
            let built = host::build_native(
                declarations.clone(),
                account.0.to_string(),
                store,
                device_account_secret,
            )
            .await
            .map_err(|message| Error::Encryption {
                code: "store".to_owned(),
                message,
            })?;
            let hooks = built.client().hooks();
            let start: jazz::tools::StartEncryption = Box::new(move |db, wake| {
                let runtime = host::Encryption::new_native(built, None, db, wake);
                DEVICE.with(|device| {
                    *device.borrow_mut() = Some(Rc::clone(&runtime));
                });
                Rc::new(Driver(runtime))
            });
            Ok(Some(ClientEncryption {
                hooks,
                start: Some(start),
                add_creator_as_member: config.add_creator_as_member,
            }))
        }
    }

    /// The keyless hooks a backend's client opens an app declaring
    /// `declarations` with; `None` for an app that declares none.
    pub(crate) fn keyless(declarations: Option<E2eeDeclarations>) -> Option<ClientEncryption> {
        Some(ClientEncryption {
            hooks: jazz_e2ee_client::KeylessHooks::hooks(declarations?),
            start: None,
            add_creator_as_member: false,
        })
    }

    struct Driver(Rc<host::Encryption>);

    impl EncryptionRuntime for Driver {
        fn after_tick(&self) {
            self.0.drive();
            TICKED.with(|ticked| ticked.notify_waiters());
        }

        fn begin_streaming_upload<'a>(
            &self,
            begin: &'a mut dyn FnMut() -> futures_util::future::LocalBoxFuture<
                'a,
                jazz::tools::Result<jazz::db::StreamingValueUpload>,
            >,
            ended: futures_util::future::LocalBoxFuture<'a, ()>,
        ) -> futures_util::future::LocalBoxFuture<
            'a,
            jazz::tools::Result<jazz::db::StreamingValueUpload>,
        > {
            Box::pin(retry_after_key(
                async || begin().await,
                |error| jazz::tools::JazzError::Write(error.to_string()),
                ended,
                || jazz::tools::JazzError::ChannelClosed,
            ))
        }

        fn link_changed(&self, online: bool) {
            self.0.set_online(online);
        }

        fn link_first_live(&self) {
            self.0.note_link_live();
        }

        fn stop(&self) {
            self.0.stop();
            DEVICE.with(|device| device.borrow_mut().take());
        }

        fn waiting_reader(&self) -> Option<Rc<dyn jazz::db::WaitingReader>> {
            Some(self.0.waiting_reader())
        }
    }

    /// The loop holds the runtime, so a client that is dropped (an open that
    /// failed after the runtime started, say) must end it, or the database it
    /// reads stays open for good.
    impl Drop for Driver {
        fn drop(&mut self) {
            self.0.stop();
        }
    }

    /// An operation's failure as this crate's error: the runtime names it
    /// `code: message`. A removal completion that a failure ended after
    /// it tried some requests comes as `removals: {"error", "outcomes"}`:
    /// its error is that failure's, as it is told alone. The outcomes are
    /// not part of [`Error::Encryption`], so they are left out here.
    fn failure(text: String) -> Error {
        if let Some(detail) = text.strip_prefix("removals: ")
            && let Ok(serde_json::Value::Object(mut detail)) = serde_json::from_str(detail)
            && let Some(serde_json::Value::String(source)) = detail.remove("error")
        {
            return failure(source);
        }
        match text.split_once(": ") {
            Some((code, message)) => Error::Encryption {
                code: code.to_owned(),
                message: message.to_owned(),
            },
            None => Error::Encryption {
                code: "error".to_owned(),
                message: text,
            },
        }
    }

    fn device() -> Result<Rc<host::Encryption>> {
        DEVICE
            .with(|device| device.borrow().clone())
            .ok_or_else(|| Error::Encryption {
                code: "closed".to_owned(),
                message: "the encryption runtime is not running".to_owned(),
            })
    }

    /// The longest a waiting call goes without polling its future again
    /// when nothing on the client ticks: the runtime's own deadlines and
    /// retry timers are read when it is polled, so a wait with the server out
    /// of reach is a slow timer, not a busy loop.
    const IDLE_POLL_MAX: Duration = Duration::from_millis(100);
    const IDLE_POLL_FIRST: Duration = Duration::from_millis(2);

    /// Polls `future` until it is done, driving the runtime's loop between
    /// polls. The runtime's futures register no waker (the host polls them),
    /// so the wait is for the client's next tick, which is when they can make
    /// progress (a store answer and a sync message each tick the client),
    /// or, while nothing ticks, a timer that backs off to [`IDLE_POLL_MAX`].
    async fn polled<T>(
        runtime: &host::Encryption,
        future: impl std::future::Future<Output = T>,
    ) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let mut idle = IDLE_POLL_FIRST;
        loop {
            // Made before the poll, so a tick between the poll and the wait
            // still wakes it (`notify_waiters` counts a `Notified` from when
            // it is made).
            let ticks = TICKED.with(Rc::clone);
            let ticked = ticks.notified();
            if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut context) {
                runtime.wake_if_owed();
                return value;
            }
            runtime.drive();
            tokio::select! {
                () = ticked => idle = IDLE_POLL_FIRST,
                () = tokio::time::sleep(idle) => idle = (idle * 2).min(IDLE_POLL_MAX),
            }
        }
    }

    /// One call of the runtime, on the client's thread. `begin` is asked
    /// when it has its turn: if it says no, the call does nothing.
    pub(super) async fn call(
        op: String,
        args: Value,
        begin: impl Fn() -> bool + 'static,
    ) -> Result<Value> {
        let runtime = device()?;
        polled(&runtime, runtime.call_if(op, args, begin))
            .await
            .map_err(failure)
    }

    /// Whether `op`, once started, answers its caller even after an
    /// interruption.
    pub(super) fn answers_regardless(op: &str) -> bool {
        host::interrupted(op) == Some(host::Interrupted::Nothing)
    }

    pub(super) fn state() -> Result<Value> {
        Ok(device()?.state())
    }

    pub(super) fn take_reports() -> Result<Vec<String>> {
        Ok(device()?.take_reports())
    }

    pub(super) async fn ready(timeout: Duration) -> Result<String> {
        let runtime = device()?;
        polled(&runtime, runtime.ready_native(timeout))
            .await
            .map(str::to_owned)
            .map_err(failure)
    }

    /// Drives the startup verification while it waits on the server. The
    /// host loop owns the work and reports any refusal.
    pub(crate) async fn start() {
        let _ = ready(Duration::from_secs(60)).await;
    }

    /// Repeats `operation` while it is refused for want of a key the runtime
    /// is preparing. Its waits for the key end with `ended`: then the
    /// original refusal's error is `ended_error`.
    pub(crate) async fn retry_after_key<T, E: From<jazz::tools::JazzError>>(
        mut operation: impl AsyncFnMut() -> std::result::Result<T, jazz::tools::JazzError>,
        preparation_error: impl Fn(Error) -> E,
        ended: impl std::future::Future<Output = ()>,
        ended_error: impl Fn() -> E,
    ) -> Result<T, E> {
        use host::WriteRetry;
        use jazz::e2ee::E2eeRefusal;
        use jazz::tools::JazzError;

        let mut error = match operation().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        let mut ended = std::pin::pin!(ended);
        let deadline = host::Encryption::write_deadline(Duration::ZERO);
        let mut repeated = false;
        let mut last = false;
        loop {
            let JazzError::KeyRefusal { refusal, original } = error else {
                return Err(error.into());
            };
            let Some(runtime) = DEVICE
                .with(|device| device.borrow().clone())
                .filter(|_| !last)
            else {
                return Err((*original).into());
            };
            let space = match refusal {
                E2eeRefusal::NeedsKey { space } | E2eeRefusal::SpacePending { space } => space,
            };
            // Native preparation runs on the client thread and wakes its
            // waiter on completion, even between database ticks.
            let retry = runtime.retry_write_with(&space, deadline, repeated, |preparation| {
                let runtime = Rc::clone(&runtime);
                tokio::task::spawn_local(async move {
                    polled(&runtime, preparation).await;
                    TICKED.with(|ticked| ticked.notify_waiters());
                });
            });
            // The preparation goes on in its own task; only this wait ends.
            let decision = tokio::select! {
                biased;
                decision = polled(&runtime, retry) => decision,
                () = ended.as_mut() => return Err(ended_error()),
            }
            .map_err(|reason| preparation_error(failure(reason)))?;
            if decision == WriteRetry::Stop {
                return Err((*original).into());
            }
            last = decision == WriteRetry::Last;
            repeated = true;
            match operation().await {
                Ok(value) => return Ok(value),
                Err(next) => error = next,
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        /// Contract: a removal completion that a store failure ended after a
        /// refusal fails with the store failure's own code and message, as
        /// before the runtime sent the outcomes with it. The text is the
        /// runtime's for that case.
        #[test]
        fn a_removal_completion_ended_by_a_failure_keeps_the_failures_code() {
            let text = format!(
                "removals: {}",
                serde_json::json!({
                    "error": "store: the private store failed: account read failed",
                    "outcomes": [{
                        "deviceId": "26b3d51b-3fd3-4d7f-a889-f2fdc5792b1e",
                        "error": "device-not-active: E2EE operation refused",
                    }],
                }),
            );
            let error = failure(text);
            assert!(
                matches!(
                    &error,
                    Error::Encryption { code, message }
                        if code == "store"
                            && message == "the private store failed: account read failed"
                ),
                "{error:?}"
            );
        }

        /// Contract: an operation's failure keeps the runtime's code and
        /// message, and text with none is `error`.
        #[test]
        fn an_operations_failure_keeps_the_runtimes_code() {
            assert!(matches!(
                failure("store: the private store failed: a: b".to_owned()),
                Error::Encryption { code, message }
                    if code == "store" && message == "the private store failed: a: b"
            ));
            assert!(matches!(
                failure("no code here".to_owned()),
                Error::Encryption { code, message } if code == "error" && message == "no code here"
            ));
        }
    }
}

/// The handle to a device's encryption runtime ([`Jazz::encryption`]).
///
/// It is always there: for an app that declares no encryption, and for a
/// backend (which is never an encryption participant), every use is refused.
/// Calls are the runtime's operations by name, the same JSON ones the Node
/// and browser bindings make (`ready`, `devices`, `challenge`, `answer`,
/// `approvalCode`, `approve`, `remove`, `requestRemoval`, `completeRemovals`,
/// `recoveryRegister`, `recoveryRestore`, `recoveryRetire`, `recoveryList`,
/// `keysDeliver`, `keysRotate`, `deviceId`, `waitingWrites`,
/// `discardWaitingWrite`, `mergeResolutionMetrics`);
/// [`Encryption::ready`] also registers or uses the account secret's
/// recovery.
#[derive(Clone)]
pub struct Encryption {
    pub(crate) jazz: Jazz,
}

macro_rules! with_runtime {
    ($encryption:expr, $arguments:expr, $job:expr) => {{
        if let Some(refusal) = $encryption.refusal() {
            return Err(refusal);
        }
        #[cfg(feature = "e2ee-client")]
        {
            $encryption.jazz.with_client($job).await
        }
        #[cfg(not(feature = "e2ee-client"))]
        {
            let _ = $arguments;
            unreachable!("no runtime without the feature")
        }
    }};
}

impl Encryption {
    fn refusal(&self) -> Option<Error> {
        match self.jazz.info.encryption {
            Participation::Device => None,
            Participation::Keyless => Some(Error::Encryption {
                code: "keyless".to_owned(),
                message: "a backend holds no encryption keys; encrypted columns are written by \
                          clients"
                    .to_owned(),
            }),
            Participation::No => Some(Error::Encryption {
                code: "not-declared".to_owned(),
                message: "this app declares no end-to-end encryption".to_owned(),
            }),
        }
    }

    /// One operation of the runtime by name, with its arguments as JSON.
    /// Its failure is [`Error::Encryption`] with the runtime's code
    /// (`approval-answered`, `no-challenge`, `approval-code-mismatch`,
    /// `device-no-longer-active`, `unsupported`, `store`, `closed`, ...).
    ///
    /// `recoveryCreate` answers `{ "phrase": ... }`, the recovery secret
    /// itself: take the string out of the answer (`Value::take`) into a
    /// zeroizing buffer, and keep no other copy.
    ///
    /// A control ([`Jazz::controlled`]) that ends before the operation has
    /// its turn withdraws it: it does nothing. After that only the wait
    /// ends: the operation goes on, and may still take effect. One whose
    /// result can't be had again (`answer`, `challenge`, `completeRemovals`,
    /// `discardWaitingWrite`) isn't cut short once it has started.
    /// [`Encryption::take_reports`] is never cut short.
    pub async fn call(&self, op: &str, args: Value) -> Result<Value> {
        // Whether the operation began before its control ended: decided once,
        // by its turn or by the end of the wait, whichever comes first.
        let began = std::sync::Arc::new(std::sync::OnceLock::new());
        let call = async {
            let began = std::sync::Arc::clone(&began);
            with_runtime!(self, (op, args, began), {
                let op = op.to_owned();
                let control = self.jazz.control.clone();
                move |_| async move {
                    let ended = move || control.as_ref().and_then(crate::CallControl::interruption);
                    let begin = {
                        let (began, ended) = (std::sync::Arc::clone(&began), ended.clone());
                        move || *began.get_or_init(|| ended().is_none())
                    };
                    let answer = plan::call(op, args, begin).await;
                    match (began.get(), ended()) {
                        (Some(false), Some(reason)) => Err(Error::Interrupted { reason }),
                        _ => answer,
                    }
                }
            })
        };
        self.until_interrupted(call, || {
            !*began.get_or_init(|| false) || !plan::answers_regardless(op)
        })
        .await
    }

    /// Waits for `call`, whose work goes on without its caller, until this
    /// handle's control ends. Then it still waits if `ends`, asked once,
    /// says no.
    async fn until_interrupted<T>(
        &self,
        call: impl Future<Output = Result<T>>,
        ends: impl FnOnce() -> bool,
    ) -> Result<T> {
        let Some(control) = &self.jazz.control else {
            return call.await;
        };
        let mut call = std::pin::pin!(call);
        let mut ended = control.signal();
        tokio::select! {
            biased;
            answer = &mut call => return answer,
            _ = ended.wait_for(|ended| *ended) => {}
        }
        if ends() {
            let reason = control.interruption().expect("the control ended");
            return Err(Error::Interrupted { reason });
        }
        call.await
    }

    /// Verifies the account, enrols this device or founds the account's
    /// first device, and, for a device account, registers recovery or
    /// recovers with the account secret. Waits up to `timeout` for the
    /// runtime's own loop (which retries while the server is out of reach).
    /// `active`, `awaiting-approval` or `reenrolled`. Closing the app (or
    /// this handle) ends the wait: [`Error::Stopped`].
    pub async fn ready(&self, timeout: Duration) -> Result<String> {
        let call = async {
            with_runtime!(self, timeout, {
                let started = std::time::Instant::now();
                move |client: jazz::tools::JazzClient| async move {
                    // The runtime's loop goes on verifying; only this wait ends.
                    tokio::select! {
                        biased;
                        ready = plan::ready(timeout.saturating_sub(started.elapsed())) => ready,
                        () = client.waits_ended() => Err(Error::Stopped),
                    }
                }
            })
        };
        self.until_interrupted(call, || true).await
    }

    /// What the runtime's loop is doing: `{ status, error, stage }`.
    pub async fn state(&self) -> Result<Value> {
        with_runtime!(self, (), |_| async { plan::state() })
    }

    /// The reports waiting, as JSON texts (`type`: `unreadable`,
    /// `missing-key`, `challenged`, `ready-failed`, `merge-fallback`,
    /// `merge-mismatch`, `merge-resolution-refused`, ...).
    pub async fn take_reports(&self) -> Result<Vec<String>> {
        with_runtime!(self, (), |_| async { plan::take_reports() })
    }

    /// How saving merged values of encrypted text columns is going on this
    /// device since it opened (E2EE protocol §5.7). Memory only: it never
    /// waits for the runtime's loop.
    pub async fn merge_resolution_metrics(&self) -> Result<MergeResolutionMetrics> {
        let value = self
            .call("mergeResolutionMetrics", Value::Object(Default::default()))
            .await?;
        serde_json::from_value(value).map_err(|error| Error::Encryption {
            code: "unsupported".to_owned(),
            message: format!("the runtime answered metrics this client cannot read: {error}"),
        })
    }
}

/// How saving merged values of encrypted text columns is going on a
/// device ([`Encryption::merge_resolution_metrics`]). Every device that
/// reads an encrypted text cell edited on two devices at once computes the
/// merge; one device that may update the row saves it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct MergeResolutionMetrics {
    /// Merges this device computed that no device has saved yet, as far
    /// as it knows.
    pub unresolved: u64,
    /// How long ago this device first saw the oldest of them, in
    /// milliseconds; `None` when there is none.
    pub oldest_unresolved_ms: Option<u64>,
    /// Merged values this device sent whose outcome it doesn't know yet.
    pub in_flight: u64,
    /// Merges of this device's own edits that it saved right after writing.
    pub resolved_by_writer: u64,
    /// Merges this device saved because it wrote the row again.
    pub resolved_by_write: u64,
    /// Merges this device saved for another device, after a live query had
    /// them unsaved for a while.
    pub resolved_by_fallback: u64,
    /// Merges another device saved first, which this device took instead.
    pub adopted: u64,
    /// Merges retried after the server found their inputs stale.
    pub retried: u64,
    /// Merges the server refused for another reason; not tried again.
    pub refused: u64,
}

impl Jazz {
    /// `stored`, the schema as the database holds it, as the app sees it when
    /// this client is a device: an encrypted column has the plaintext type
    /// its declaration names (a `title` the app writes as a string, though it
    /// is stored as sealed bytes), and the equality token columns are not
    /// there. For converting the values an app writes and reads and typing
    /// its queries; the schema sent to the database, and its hash, stay as
    /// stored. Any other client gets `stored` unchanged.
    pub fn plain_schema(&self, mut stored: jazz::tools::Schema) -> jazz::tools::Schema {
        let Some(declarations) = &self.info.declarations else {
            return stored;
        };
        if self.info.encryption != Participation::Device {
            return stored;
        }
        for (name, entry) in &declarations.tables {
            let Some(table) = stored.get_mut(&jazz::tools::TableName::new(name)) else {
                continue;
            };
            table
                .columns
                .columns
                .retain(|column| !is_equality_token_column(Some(entry), column.name_str()));
            for column in &mut table.columns.columns {
                if let Some(declared) = entry.columns.get(column.name.as_str()) {
                    column.column_type = declared.plain.column_type.clone();
                    column.nullable = declared.plain.nullable;
                }
            }
        }
        stored
    }

    /// The handle to this app's end-to-end encryption.
    pub fn encryption(&self) -> Encryption {
        Encryption { jazz: self.clone() }
    }
}

/// Starts the verification at open, for a device.
#[cfg(feature = "e2ee-client")]
pub(crate) fn spawn_start() {
    tokio::task::spawn_local(plan::start());
}

/// Retries a write that failed for want of a key when a device runtime is
/// running. The wait for the key ends with `client`'s waits (the app or the
/// handle closing): [`Error::Stopped`].
#[doc(hidden)]
pub async fn with_key_wait<T>(
    client: &jazz::tools::JazzClient,
    mut operation: impl FnMut() -> std::result::Result<T, jazz::tools::JazzError>,
) -> Result<T> {
    #[cfg(feature = "e2ee-client")]
    {
        plan::retry_after_key(
            async || operation(),
            std::convert::identity,
            client.waits_ended(),
            || Error::Stopped,
        )
        .await
    }
    #[cfg(not(feature = "e2ee-client"))]
    {
        let _ = client;
        operation().map_err(Error::from)
    }
}
