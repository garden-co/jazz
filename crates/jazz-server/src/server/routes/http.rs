//! HTTP endpoint handlers, request/response DTOs, and HTTP-specific helpers.

//! HTTP routes for the Jazz server.

use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};

use crate::middleware::auth::validate_admin_secret;
use crate::server::catalogue::MigrationGraph;
use crate::server::{ServerState, ShutdownPhase};
use jazz::tools::public_schema::{Schema, TablePolicies};
use jazz::tools::transport_error::ErrorResponse;

use super::utils::{parse_app_id_param, parse_schema_hash_param, unix_timestamp_millis};

/// Admin secret presented in the `X-Jazz-Admin-Secret` request header, if any.
pub(super) fn admin_secret_header(headers: &HeaderMap) -> Option<&str> {
    headers
        .get("X-Jazz-Admin-Secret")
        .and_then(|v| v.to_str().ok())
}

/// Reject the request with a JSON unauthorized body unless it carries the
/// configured admin secret.
#[allow(clippy::result_large_err)] // handlers return axum `Response` errors as-is
fn require_admin(state: &ServerState, headers: &HeaderMap) -> Result<(), Response> {
    validate_admin_secret(admin_secret_header(headers), &state.auth_config)
        .map_err(|(status, msg)| (status, Json(ErrorResponse::unauthorized(msg))).into_response())
}

fn error_response(status: StatusCode, body: ErrorResponse) -> Response {
    (status, Json(body)).into_response()
}

fn bad_request(message: impl Into<String>) -> Response {
    error_response(StatusCode::BAD_REQUEST, ErrorResponse::bad_request(message))
}

fn not_found(message: impl Into<String>) -> Response {
    error_response(StatusCode::NOT_FOUND, ErrorResponse::not_found(message))
}

/// Map a catalogue read failure to a 500 naming what could not be read.
fn read_failed<E: std::fmt::Display>(what: &'static str) -> impl FnOnce(E) -> Response {
    move |err| {
        error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorResponse::internal(format!("failed to read {what}: {err}")),
        )
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SchemaSummary {
    hash: String,
    published_at: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(super) struct SchemaSummaryResponse {
    schemas: Vec<SchemaSummary>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StoredSchemaResponse {
    schema: Schema,
    published_at: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct AdminSubscriptionIntrospectionParams {
    #[serde(rename = "appId")]
    app_id: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AdminSubscriptionIntrospectionResponse {
    app_id: String,
    generated_at: u64,
    queries: Vec<serde_json::Value>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PublishedBundleView {
    bundle: String,
    schema_hash: String,
    published_at: u64,
    permissions: std::collections::HashMap<String, TablePolicies>,
}

#[derive(Debug, Serialize)]
pub(super) struct PublishedBundlesResponse {
    /// Oldest first; the last is what a backend booting now pins to.
    bundles: Vec<PublishedBundleView>,
}

#[derive(Debug, Serialize)]
pub(super) struct ShutdownResponse {
    status: &'static str,
}

/// Return the catalogue schema for the given hash plus its publish timestamp.
///
/// Requires a valid admin secret; returns 404 if no schema exists for the hash.
#[allow(
    clippy::result_large_err,
    reason = "Axum handlers return the HTTP error response directly"
)]
pub(super) async fn schema_handler(
    State(state): State<Arc<ServerState>>,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Json<StoredSchemaResponse>, Response> {
    let hash_text = params
        .get("hash")
        .ok_or_else(|| bad_request("missing schema hash"))?;
    require_admin(&state, &headers)?;
    let schema_hash = parse_schema_hash_param(hash_text).map_err(bad_request)?;

    let schema = state
        .catalogue
        .known_schema(&state.catalogue_store, &schema_hash)
        .map_err(read_failed("schema catalogue"))?
        .ok_or_else(|| not_found(format!("schema catalogue not found for hash {schema_hash}")))?;
    let published_at = state
        .catalogue
        .schema_published_at(&state.catalogue_store, &schema_hash)
        .map_err(read_failed("schema publish timestamp"))?;
    tracing::info!(
        requested_hash = %schema_hash.short(),
        "schema request: returning requested hash"
    );
    Ok(Json(StoredSchemaResponse {
        schema,
        published_at,
    }))
}

/// Return all known schema hashes from catalogue state.
///
/// Requires a valid admin secret.
#[allow(
    clippy::result_large_err,
    reason = "Axum handlers return the HTTP error response directly"
)]
pub(super) async fn schema_hashes_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Result<Json<SchemaSummaryResponse>, Response> {
    require_admin(&state, &headers)?;

    let hashes = state
        .catalogue
        .known_schema_hashes(&state.catalogue_store)
        .map_err(read_failed("schema hashes"))?;
    let mut schemas = Vec::with_capacity(hashes.len());
    for hash in &hashes {
        let published_at = state
            .catalogue
            .schema_published_at(&state.catalogue_store, hash)
            .map_err(read_failed("schema publish timestamp"))?;
        schemas.push(SchemaSummary {
            hash: hash.to_string(),
            published_at,
        });
    }
    Ok(Json(SchemaSummaryResponse { schemas }))
}

/// Return whether two known schema hashes are connected by non-draft uploaded migrations.
///
/// Requires a valid admin secret.
#[allow(
    clippy::result_large_err,
    reason = "Axum handlers return the HTTP error response directly"
)]
pub(super) async fn migration_graph_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Result<Json<MigrationGraph>, Response> {
    require_admin(&state, &headers)?;
    let graph = state
        .catalogue
        .migration_graph(&state.catalogue_store)
        .map_err(read_failed("migration graph"))?;
    Ok(Json(graph))
}

/// Every bundle the core has published, with its permissions: what an
/// admin reads to see what a session pinned to a bundle may do.
#[allow(
    clippy::result_large_err,
    reason = "Axum handlers return the HTTP error response directly"
)]
pub(super) async fn published_bundles_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Result<Json<PublishedBundlesResponse>, Response> {
    require_admin(&state, &headers)?;
    let bundles = state
        .catalogue_store
        .published_bundles()
        .into_iter()
        .map(|bundle| PublishedBundleView {
            bundle: bundle.id.to_string(),
            schema_hash: bundle.schema.to_string(),
            published_at: bundle.published_at,
            permissions: bundle
                .permissions
                .into_iter()
                .map(|(table, policies)| (table.to_string(), policies))
                .collect(),
        })
        .collect();
    Ok(Json(PublishedBundlesResponse { bundles }))
}

pub(super) async fn admin_subscription_introspection_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Query(params): Query<AdminSubscriptionIntrospectionParams>,
) -> impl IntoResponse {
    if let Err(response) = require_admin(&state, &headers) {
        return response;
    }

    let Some(app_id_text) = params.app_id.as_deref() else {
        return bad_request("appId query parameter is required");
    };

    let requested_app_id = match parse_app_id_param(app_id_text) {
        Ok(app_id) => app_id,
        Err(message) => return bad_request(message),
    };

    if requested_app_id != state.app_id {
        return not_found(format!("app not found: {}", app_id_text.trim()));
    }

    Json(AdminSubscriptionIntrospectionResponse {
        app_id: state.app_id.to_string(),
        generated_at: unix_timestamp_millis(),
        queries: Vec::new(),
    })
    .into_response()
}

pub(super) async fn internal_shutdown_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Err(response) = require_admin(&state, &headers) {
        return response;
    }

    let first_request = state.shutdown.request_shutdown();
    let status = if first_request {
        "shutting_down"
    } else {
        "already_shutting_down"
    };

    (StatusCode::ACCEPTED, Json(ShutdownResponse { status })).into_response()
}

pub(super) async fn health_handler(State(state): State<Arc<ServerState>>) -> impl IntoResponse {
    // A runtime that failed and could not restart serves no sync: ask to be
    // restarted.
    if let Some(fault) = state.store.as_ref().and_then(|store| store.fault()) {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "status": "unhealthy",
                "reason": fault
            })),
        )
            .into_response();
    }
    let mut phase = state.shutdown.phase();
    if !state.shutdown.is_shutting_down() && phase.is_running() {
        let mut health = serde_json::json!({
            "status": "healthy"
        });
        // Read workers that cannot serve leave the server healthy (their
        // reads run on the store thread), but say so.
        if let Some(workers) = state.store.as_ref().and_then(|store| store.read_workers()) {
            health["readWorkers"] = serde_json::to_value(workers).unwrap_or_default();
            if let Some(serde_json::Value::Object(usage)) = state
                .store
                .as_ref()
                .and_then(|store| store.read_worker_usage())
                .and_then(|usage| serde_json::to_value(usage).ok())
                && let Some(shown) = health["readWorkers"].as_object_mut()
            {
                shown.extend(usage);
            }
        }
        // Healthy while it warms: it serves, only some reads are still cold.
        if let Some((read, of)) = state.warmup.get() {
            health["warming"] = serde_json::json!({ "readBytes": read, "ofBytes": of });
        }
        return Json(health).into_response();
    }
    if phase.is_running() {
        phase = ShutdownPhase::ShuttingDown;
    }

    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({
            "status": "shutting_down",
            "phase": phase
        })),
    )
        .into_response()
}

/// `/bundles`: publish a complete, validated deployment as a permissions
/// bundle that sessions are pinned to. Nothing becomes current. Detached
/// execution makes request cancellation independent of the durable commit.
pub(super) async fn publish_bundle_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    body: Result<
        Json<crate::server::deployment::DeployBody>,
        axum::extract::rejection::JsonRejection,
    >,
) -> Response {
    if let Err(response) = require_admin(&state, &headers) {
        return response;
    }
    let request = match body {
        Ok(Json(request)) => request,
        Err(error) => {
            let status = if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
                error.status()
            } else {
                StatusCode::BAD_REQUEST
            };
            return (status, Json(ErrorResponse::bad_request(error.body_text()))).into_response();
        }
    };
    match tokio::spawn(crate::server::deployment::deploy_body(state, request)).await {
        Ok(Ok(response)) => (StatusCode::OK, Json(response)).into_response(),
        Ok(Err(error)) => (error.status, Json(error.body)).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse::internal(error.to_string())),
        )
            .into_response(),
    }
}

/// A destructive admin operation, serialized with deployment and session admission.
pub(super) async fn reset_client_dbs_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Response {
    let runtime = match admin_runtime(&state, &headers) {
        Ok(runtime) => runtime,
        Err(response) => return response,
    };
    match runtime.reset_client_dbs().await {
        Ok(generation) => {
            Json(serde_json::json!({"clientDbGeneration":generation})).into_response()
        }
        Err(message) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorResponse::internal(message),
        ),
    }
}

/// `jazz.truncateHistory`: for the app's backend only (the admin secret).
/// Truncates the history of the listed rows (SPEC 4 §4.10); see
/// [`crate::portable::history`].
pub(super) async fn truncate_history_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<crate::portable::history::RowsRequest>,
) -> Response {
    let runtime = match admin_runtime(&state, &headers) {
        Ok(runtime) => runtime,
        Err(response) => return response,
    };
    rows_answer(
        runtime
            .truncate_history(request.table.clone(), request.rows())
            .await
            .map(|result| result.map(Into::into)),
    )
}

/// `jazz.eraseRows`: for the app's backend only (the admin secret). Erases
/// the listed rows (SPEC 4 §4.11); see [`crate::portable::history`].
pub(super) async fn erase_rows_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<crate::portable::history::RowsRequest>,
) -> Response {
    let runtime = match admin_runtime(&state, &headers) {
        Ok(runtime) => runtime,
        Err(response) => return response,
    };
    rows_answer(
        runtime
            .erase_rows(request.table.clone(), request.rows())
            .await
            .map(|result| result.map(Into::into)),
    )
}

/// The runtime an admin request runs on: refused unless its secret holds
/// and the app's runtime is running.
#[allow(clippy::result_large_err)]
fn admin_runtime(
    state: &Arc<ServerState>,
    headers: &HeaderMap,
) -> Result<crate::server::ServerRuntimeHandle, Response> {
    require_admin(state, headers)?;
    state.runtime_for_client().ok_or_else(|| {
        error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorResponse::internal("the app's runtime is not running"),
        )
    })
}

/// The answer to a truncation or erasure.
fn rows_answer(
    result: Result<Result<crate::portable::history::RowsResponse, jazz::db::Error>, String>,
) -> Response {
    use crate::portable::history::refusal_status;
    match result {
        Ok(Ok(response)) => Json(response).into_response(),
        Ok(Err(error)) => {
            let status = StatusCode::from_u16(refusal_status(&error))
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let body = match status {
                StatusCode::BAD_REQUEST => ErrorResponse::bad_request(error.message),
                _ => ErrorResponse::internal(error.message),
            };
            error_response(status, body)
        }
        Err(error) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorResponse::internal(error),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::super::create_router;
    use crate::server::{ServerBuilder, ServerState, StorageBackend};
    use axum::body::{self, Body};
    use axum::http::{Request, StatusCode};
    use jazz::tools::AppId;
    use serde_json::Value as JsonValue;
    use std::sync::Arc;
    use tower::ServiceExt;

    async fn health(state: Arc<ServerState>) -> (StatusCode, JsonValue) {
        let response = create_router(state)
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .expect("health request"),
            )
            .await
            .expect("health response");
        let status = response.status();
        let body = body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("health body");
        (status, serde_json::from_slice(&body).expect("health json"))
    }

    /// A file store started with its defaults runs no read workers, and
    /// `/health` says nothing about them; one with them on says how many.
    #[tokio::test]
    async fn health_shows_a_file_stores_read_workers() {
        use crate::runtime::ReadWorkers;
        let schema = jazz::tools::SchemaBuilder::new()
            .table(
                jazz::tools::TableSchema::builder("items")
                    .column("title", jazz::tools::ColumnType::Text),
            )
            .build();
        // The default: `JAZZ_READ_WORKERS` if the run sets it, else none.
        let default = ReadWorkers::from_env().unwrap_or(ReadWorkers::Off);
        for (setting, governed, workers) in [
            (None, false, default.count_without_governor()),
            (None, true, default.count()),
            // A server the app runs itself: no governor, one on Auto.
            (Some(ReadWorkers::Auto), false, 1),
            // `run_until`'s: Auto in full.
            (Some(ReadWorkers::Auto), true, ReadWorkers::Auto.count()),
            (Some(ReadWorkers::Off), true, 0),
            (Some(ReadWorkers::Count(3)), false, 3),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut builder = ServerBuilder::new(AppId::from_name("health-workers"))
                .with_schema(schema.clone())
                .with_storage(StorageBackend::Persistent {
                    path: dir.path().to_path_buf(),
                });
            if let Some(setting) = setting {
                builder = builder.with_read_workers(setting);
            }
            if governed {
                builder = builder.with_memory_governor();
            }
            let built = builder.build().await.expect("build a file store");
            let (status, json) = health(built.state.clone()).await;
            assert_eq!(status, StatusCode::OK);
            if workers == 0 {
                assert_eq!(
                    json,
                    serde_json::json!({ "status": "healthy" }),
                    "{setting:?}"
                );
            } else {
                assert_eq!(
                    json,
                    serde_json::json!({
                        "status": "healthy",
                        "readWorkers": {
                            "workers": workers,
                            "fallbacks": 0,
                            // No worker has read yet, so none is open.
                            "open": 0,
                            "allowed": workers,
                            "cacheBytes": vec![0; workers],
                            "shedReads": 0,
                        },
                    }),
                    "{setting:?}"
                );
            }
            drop(built);
        }
    }

    #[tokio::test]
    async fn core_topology_remains_healthy_without_a_runtime_shell() {
        let state = ServerBuilder::new(AppId::from_name("health-core"))
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build core")
            .state;
        assert!(state.runtime_for_client().is_none());

        let (status, json) = health(state).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json, serde_json::json!({ "status": "healthy" }));
    }

    /// A core warming its store is healthy and says how far it has come;
    /// once warm, `/health` is plain healthy again.
    #[tokio::test]
    async fn a_warming_core_is_healthy_and_reports_progress() {
        let state = ServerBuilder::new(AppId::from_name("health-warming"))
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build core")
            .state;
        state.warmup.set_for_test(10, 40);

        let (status, json) = health(state).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            json,
            serde_json::json!({
                "status": "healthy",
                "warming": { "readBytes": 10, "ofBytes": 40 }
            })
        );
    }

    /// A file store with read workers that is still warming shows both in
    /// `/health`: its read workers, and how far the warm-up has come.
    #[tokio::test]
    async fn a_warming_core_shows_its_read_workers_and_its_progress() {
        let dir = tempfile::tempdir().unwrap();
        let built = ServerBuilder::new(AppId::from_name("health-warming-workers"))
            .with_schema(
                jazz::tools::SchemaBuilder::new()
                    .table(
                        jazz::tools::TableSchema::builder("items")
                            .column("title", jazz::tools::ColumnType::Text),
                    )
                    .build(),
            )
            .with_storage(StorageBackend::Persistent {
                path: dir.path().to_path_buf(),
            })
            .with_read_workers(crate::runtime::ReadWorkers::Count(2))
            .build()
            .await
            .expect("build a file store");
        built.state.warmup.set_for_test(10, 40);

        let (status, json) = health(built.state.clone()).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["status"], "healthy");
        assert_eq!(json["readWorkers"]["workers"], 2);
        assert_eq!(
            json["warming"],
            serde_json::json!({ "readBytes": 10, "ofBytes": 40 })
        );
        drop(built);
    }

    /// A runtime that panics is restarted and the server stays healthy. One
    /// that panics again soon after stays stopped: the server answers 503
    /// with why, so it is restarted.
    #[tokio::test]
    async fn a_runtime_that_cannot_restart_makes_the_server_unhealthy() {
        let state = ServerBuilder::new(AppId::from_name("health-fault"))
            .with_schema(
                jazz::tools::public_schema::SchemaBuilder::new()
                    .table(
                        jazz::tools::public_schema::TableSchema::builder("notes")
                            .column("body", jazz::tools::public_schema::ColumnType::Text),
                    )
                    .build(),
            )
            .with_storage(StorageBackend::InMemory)
            .build()
            .await
            .expect("build server")
            .state;
        let runtime = state.runtime_for_client().expect("a runtime");

        let panicked = runtime
            .with_db_for_test::<()>(|_| panic!("injected runtime failure"))
            .await;
        assert!(panicked.is_err());
        let (status, json) = health(Arc::clone(&state)).await;
        assert_eq!(status, StatusCode::OK, "restarted: {json}");

        let _ = runtime
            .with_db_for_test::<()>(|_| panic!("injected runtime failure"))
            .await;
        // The caller hears of the panic as it unwinds; host work queued
        // after it runs once the store thread has handled it.
        state
            .store
            .as_ref()
            .expect("a store")
            .kv(jazz::host::HostTable::new("probe"))
            .expect("host table")
            .write_many(&[(b"k".to_vec(), b"v".to_vec())])
            .expect("host tables stay available");
        let (status, json) = health(state).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(json["status"], "unhealthy");
        let reason = json["reason"].as_str().expect("a reason");
        assert!(reason.contains("injected runtime failure"), "{reason}");
    }
}
