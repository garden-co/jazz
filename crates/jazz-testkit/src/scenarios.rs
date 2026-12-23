#![allow(clippy::wrong_self_convention)]

use std::future::Future;
use std::time::Duration;

use jazz::query::Query;
use jazz::tools::native_transport_connector::NativeTransportConnector;
use jazz::tools::sync::ClientId;
use jazz::tools::{
    AppContext, ClientStorage, DurabilityTier, JazzClient, ObjectId, OrderedRowDelta, Schema,
    SubscriptionStream, SubscriptionStreamItem, TransactionId, Value,
};
use jazz_server::{JazzServer, TEST_JWT_ISSUER};
use serde::Deserialize;
use serde_json::Value as JsonValue;

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(50);
const DEFAULT_ROWS_TIMEOUT: Duration = Duration::from_secs(25);
const DEFAULT_STREAM_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub use jazz::tools::test_support::{QueryRows, wait_for_query, wait_for_query_results};
pub use jazz_server::push_catalogue_in_memory;

pub use crate::permissions::{
    PublishedBundle, allow_all_permissions, deny_all_select_permissions,
    publish_allow_all_permissions, publish_permissions, schema_deployment,
};

enum TestingClientAuth {
    Admin,
    User,
    Claims(JsonValue),
}

/// Builder-style helper for test clients backed by `JazzServer`.
///
/// Supports the three common auth shapes used across the integration suite:
/// admin-capable clients, and user sessions (with default or custom claims)
/// that the app's backend states with its secret, as `createJazz` relays its
/// users' clients. A core admits nothing else.
pub struct TestingClient<'a> {
    server: Option<&'a JazzServer>,
    schema: Option<Schema>,
    user_id: Option<String>,
    auth: TestingClientAuth,
    storage: ClientStorage,
    transport_control: Option<crate::TransportControl>,
    ready_table: Option<String>,
    ready_timeout: Option<Duration>,
}

impl<'a> TestingClient<'a> {
    pub fn builder() -> Self {
        Self {
            server: None,
            schema: None,
            user_id: None,
            auth: TestingClientAuth::User,
            storage: ClientStorage::Memory,
            transport_control: None,
            ready_table: None,
            ready_timeout: None,
        }
    }

    pub fn with_server(mut self, server: &'a JazzServer) -> Self {
        self.server = Some(server);
        self
    }

    pub fn with_schema(mut self, schema: Schema) -> Self {
        self.schema = Some(schema);
        self
    }

    pub fn with_user_id(mut self, user_id: impl Into<String>) -> Self {
        let user_id = user_id.into();
        self.user_id = Some(user_id);
        self
    }

    pub fn as_admin(mut self) -> Self {
        self.auth = TestingClientAuth::Admin;
        self
    }

    pub fn as_user(mut self) -> Self {
        self.auth = TestingClientAuth::User;
        self
    }

    pub fn with_claims(mut self, claims: JsonValue) -> Self {
        self.auth = TestingClientAuth::Claims(claims);
        self
    }

    pub fn ready_on(mut self, table: impl Into<String>, timeout: Duration) -> Self {
        self.ready_table = Some(table.into());
        self.ready_timeout = Some(timeout);
        self
    }

    /// Attach an explicit network gate to this client's server connections.
    pub fn with_transport_control(mut self, control: crate::TransportControl) -> Self {
        self.transport_control = Some(control);
        self
    }

    pub fn with_persistent_storage(mut self) -> Self {
        self.storage = ClientStorage::Persistent;
        self
    }

    pub async fn connect(self) -> JazzClient {
        self.connect_with_context().await.1
    }

    pub async fn connect_with_context(self) -> (AppContext, JazzClient) {
        let ready_table = self.ready_table.clone();
        let ready_timeout = self.ready_timeout;
        let mut context = self.build_context();
        enroll_test_context_with_admin_secret(
            self.server
                .expect("TestingClient requires `with_server(...)`")
                .admin_secret(),
            &mut context,
        )
        .await
        .expect("enroll test user");

        let connector = self.controlled_connector(std::sync::Arc::new(
            jazz_native_transport::NativeWebSocketConnector,
        ));
        let client = JazzClient::connect_with_native_transport(context.clone(), connector)
            .await
            .expect("connect test client");

        if let Some(ready_table) = ready_table {
            wait_for_remote_query_ready(
                &client,
                &ready_table,
                ready_timeout.expect("ready timeout should be set when ready table is set"),
            )
            .await;
        }

        (context, client)
    }

    fn controlled_connector(
        &self,
        inner: std::sync::Arc<dyn NativeTransportConnector>,
    ) -> std::sync::Arc<dyn NativeTransportConnector> {
        match &self.transport_control {
            Some(control) => std::sync::Arc::new(crate::transport_control::ControlledConnector {
                control: control.clone(),
                inner,
            }),
            None => inner,
        }
    }

    /// Builds a fresh test-client context.
    ///
    /// Each call allocates a new client data directory. If you need both the
    /// connected client and the matching context for a later reconnect, prefer
    /// `connect_with_context`.
    pub fn build_context(&self) -> AppContext {
        self.build_context_for_reuse()
    }

    fn build_context_for_reuse(&self) -> AppContext {
        let user_id = self
            .user_id
            .as_deref()
            .expect("TestingClient requires `with_user_id(...)` before building");
        let mut context = self
            .server
            .expect("TestingClient requires `with_server(...)` before building")
            .make_client_context_for_user(
                self.schema
                    .clone()
                    .expect("TestingClient requires `with_schema(...)` before building"),
                user_id,
            );
        context.client_id = ClientId::parse(user_id);

        match &self.auth {
            TestingClientAuth::Admin => {
                context.admin_secret = Some(
                    self.server
                        .expect("TestingClient requires `with_server(...)` before building")
                        .admin_secret()
                        .to_string(),
                );
            }
            TestingClientAuth::User => {
                context.backend_session = Some(
                    jazz::tools::Session::new(TEST_JWT_ISSUER, user_id)
                        .with_claims(serde_json::json!({ "role": "user" })),
                );
            }
            TestingClientAuth::Claims(claims) => {
                context.backend_session = Some(
                    jazz::tools::Session::new(TEST_JWT_ISSUER, user_id).with_claims(claims.clone()),
                );
            }
        }

        context.storage = self.storage;
        context
    }
}

/// Explicit positive-fixture enrollment, outside the client context lifecycle:
/// the backend enrolls the user its session names (with the core's admin
/// secret, as `createJazz` does) and the session then carries that account.
/// Generic `connect` never enrolls; admission-negative tests rely on that.
/// For a [`JazzServer`] with its default admin secret.
pub async fn enroll_test_context(context: &mut AppContext) -> jazz::tools::Result<()> {
    enroll_test_context_with_admin_secret(JazzServer::ADMIN_SECRET, context).await
}

/// [`enroll_test_context`] for a core this process did not start.
pub async fn enroll_test_context_with_admin_secret(
    admin_secret: &str,
    context: &mut AppContext,
) -> jazz::tools::Result<()> {
    use jazz::tools::JazzError;
    if context.server_url.is_empty() {
        return Ok(());
    }
    let Some(session) = context.backend_session.as_mut() else {
        return Ok(());
    };
    let identity = jazz::account_registry::Principal {
        issuer: session.issuer.clone(),
        subject: session.user_id.clone(),
    };
    let response = jazz_server::http_client_builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| JazzError::Connection(error.to_string()))?
        .post(format!(
            "{}/apps/{}/admin/accounts/login-or-register",
            context.server_url.trim_end_matches('/'),
            context.app_id
        ))
        .header("X-Jazz-Admin-Secret", admin_secret)
        .json(&serde_json::json!({ "identity": identity }))
        .send()
        .await
        .map_err(|error| JazzError::Connection(error.to_string()))?;
    if !response.status().is_success() {
        return Err(JazzError::Connection(format!(
            "fixture account admission failed: {}",
            response.status()
        )));
    }
    #[derive(Deserialize)]
    struct Admission {
        account: jazz::account_registry::AccountId,
        identity: jazz::account_registry::Principal,
    }
    let admitted: Admission = response
        .json()
        .await
        .map_err(|error| JazzError::Connection(error.to_string()))?;
    if admitted.identity != identity {
        return Err(JazzError::Connection(
            "fixture account admission identity mismatch".into(),
        ));
    }
    session.account_id = Some(admitted.account);
    context.account_id = Some(admitted.account);
    Ok(())
}

pub async fn connect_ready_client(
    server: &JazzServer,
    schema: &Schema,
    user_id: &str,
    ready_table: &str,
    ready_timeout: Duration,
) -> JazzClient {
    TestingClient::builder()
        .with_server(server)
        .with_schema(schema.clone())
        .with_user_id(user_id)
        .as_admin()
        .ready_on(ready_table, ready_timeout)
        .connect()
        .await
}

pub async fn connect_ready_user(
    server: &JazzServer,
    schema: &Schema,
    user_id: &str,
    ready_table: &str,
    ready_timeout: Duration,
) -> JazzClient {
    TestingClient::builder()
        .with_server(server)
        .with_schema(schema.clone())
        .with_user_id(user_id)
        .as_user()
        .ready_on(ready_table, ready_timeout)
        .connect()
        .await
}

pub async fn connect_ready_claims(
    server: &JazzServer,
    schema: &Schema,
    user_id: &str,
    claims: JsonValue,
    ready_table: &str,
    ready_timeout: Duration,
) -> JazzClient {
    TestingClient::builder()
        .with_server(server)
        .with_schema(schema.clone())
        .with_user_id(user_id)
        .with_claims(claims)
        .ready_on(ready_table, ready_timeout)
        .connect()
        .await
}

/// Polls an async predicate until it returns a value or the timeout expires.
///
/// This is the lowest-level waiting primitive used by the test helpers in this
/// module.
pub async fn wait_for<T, F, Fut>(
    timeout: Duration,
    description: impl Into<String>,
    mut check: F,
) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let description = description.into();
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if let Some(value) = check().await {
            return value;
        }

        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for {description}");
        }

        tokio::time::sleep(DEFAULT_POLL_INTERVAL).await;
    }
}

/// Waits until a trivial GlobalServer query against `table` succeeds.
///
/// Tests use this after connecting a client so subscription and query checks do
/// not race the initial schema/catalogue sync.
pub async fn wait_for_remote_query_ready(client: &JazzClient, table: &str, timeout: Duration) {
    wait_for_query(
        client,
        Query::from(table),
        jazz::tools::ReadTier::Remote,
        timeout,
        format!("GlobalServer query readiness for {table}"),
        |_| Some(()),
    )
    .await;
}

/// Waits until every committed transaction reaches Global (Core) durability.
pub async fn wait_for_global_txs(client: &JazzClient, transaction_ids: &[TransactionId]) {
    for &transaction_id in transaction_ids {
        tokio::time::timeout(
            Duration::from_secs(15),
            client.wait_for_transaction(transaction_id, DurabilityTier::GlobalServer),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("transaction {transaction_id} timed out waiting for Global durability")
        })
        .unwrap_or_else(|error| {
            panic!("transaction {transaction_id} failed waiting for Global durability: {error}")
        });
    }
}

/// Re-runs a GlobalServer query until its rows satisfy the matcher, using the
/// module's default row timeout.
pub async fn wait_for_rows<T, F>(
    client: &JazzClient,
    query: Query,
    description: impl Into<String>,
    check_rows: F,
) -> T
where
    F: FnMut(QueryRows) -> Option<T>,
{
    wait_for_query(
        client,
        query,
        jazz::tools::ReadTier::Remote,
        DEFAULT_ROWS_TIMEOUT,
        description,
        check_rows,
    )
    .await
}

pub async fn wait_for_visible_row(
    client: &JazzClient,
    query: Query,
    description: impl Into<String>,
    row_id: ObjectId,
    expected: Vec<Value>,
) -> QueryRows {
    wait_for_rows(client, query, description, |rows| {
        has_row(&rows, row_id, &expected).then_some(rows)
    })
    .await
}

/// Reads subscription deltas until the accumulated log satisfies the provided
/// predicate or the timeout expires.
///
/// The matching delta is appended to `log` before the predicate is checked
/// again, so callers can assert against the full sequence of observed changes.
pub async fn wait_for_subscription_update<F>(
    stream: &mut SubscriptionStream,
    log: &mut Vec<OrderedRowDelta>,
    timeout: Duration,
    description: impl Into<String>,
    mut predicate: F,
) where
    F: FnMut(&[OrderedRowDelta]) -> bool,
{
    let description = description.into();
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if predicate(log) {
            return;
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            panic!("timed out waiting for {description}; observed log: {log:#?}");
        }

        let item = tokio::time::timeout(deadline - now, stream.next())
            .await
            .unwrap_or_else(|_| {
                panic!("timed out waiting for {description}; observed log: {log:#?}")
            })
            .unwrap_or_else(|| {
                panic!("subscription stream closed while waiting for {description}")
            });
        let delta = match item {
            SubscriptionStreamItem::Delta(delta) => delta,
            SubscriptionStreamItem::Rejected { reason, .. } => {
                panic!("subscription rejected while waiting for {description}: {reason:?}")
            }
        };

        log.push(delta);
    }
}

/// Collects any subscription deltas that arrive within a fixed window.
///
/// This is useful for asserting that no extra updates were broadcast after an
/// operation, while still recording any unexpected deltas for debug output.
pub async fn collect_stream_deltas(
    stream: &mut SubscriptionStream,
    log: &mut Vec<OrderedRowDelta>,
    duration: Duration,
) {
    let deadline = tokio::time::Instant::now() + duration;

    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return;
        }

        let next_wait = (deadline - now).min(DEFAULT_STREAM_POLL_INTERVAL);
        match tokio::time::timeout(next_wait, stream.next()).await {
            Ok(Some(SubscriptionStreamItem::Delta(delta))) => log.push(delta),
            Ok(Some(SubscriptionStreamItem::Rejected { reason, .. })) => {
                panic!("subscription rejected while collecting deltas: {reason:?}")
            }
            Ok(None) => return,
            Err(_) => continue,
        }
    }
}

/// Returns true if any logged add contains every expected named field value.
pub fn has_added(log: &[OrderedRowDelta], expected: &[(&str, Value)]) -> bool {
    log.iter().any(|delta| {
        delta.added.iter().any(|change| {
            expected
                .iter()
                .all(|(name, value)| change.row.get(name) == Some(value))
        })
    })
}

/// Returns true if any logged subscription delta contains `id` in its added set.
pub fn has_added_id(log: &[OrderedRowDelta], id: ObjectId) -> bool {
    log.iter()
        .any(|delta| delta.added.iter().any(|change| change.id == id))
}

/// Returns true if any logged subscription delta contains `id` in its removed set.
pub fn has_removed(log: &[OrderedRowDelta], id: ObjectId) -> bool {
    log.iter()
        .any(|delta| delta.removed.iter().any(|change| change.id == id))
}

/// Returns true if any logged subscription delta contains `id` in its updated set.
pub fn has_updated(log: &[OrderedRowDelta], id: ObjectId) -> bool {
    log.iter()
        .any(|delta| delta.updated.iter().any(|change| change.id == id))
}

/// Returns true if any logged subscription delta references `id` as an add,
/// update, or removal.
pub fn has_any_change(log: &[OrderedRowDelta], id: ObjectId) -> bool {
    has_added_id(log, id) || has_updated(log, id) || has_removed(log, id)
}

pub fn has_row(rows: &QueryRows, row_id: ObjectId, expected: &[Value]) -> bool {
    rows.iter()
        .any(|(id, values)| *id == row_id && values.as_slice() == expected)
}

pub fn lacks_row(rows: &QueryRows, row_id: ObjectId) -> bool {
    rows.iter().all(|(id, _)| *id != row_id)
}
