//! Account control endpoints, for the app's backend: it vouches for the
//! identities it names with its admin secret.
use crate::portable::accounts::{
    self, AccountResponse, FoundDeviceAccountRequest, IdentityRequest, LinkRequest, RegistryError,
    RevokeRequest, RevokeSessionsRequest, RevokeSessionsResponse, RouteFailure, registry_failure,
};
use crate::portable::device_account_keys;
use crate::server::ServerState;
use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use jazz::account_registry::{AccountCommand, AccountId, Assignment, Principal};
use jazz::tools::identity::{DeviceAccountKeyPublish, SignInMechanism};
use jazz::tools::transport_error::{UnauthenticatedCode, UnauthenticatedResponse};
use std::sync::Arc;
use uuid::Uuid;

/// A refused request: a `text/plain` code, or `{"error": code}` for the
/// refusals of device-account keys and the stage.
#[derive(Debug)]
pub(super) struct Failure {
    status: StatusCode,
    body: &'static str,
    json: bool,
}

impl From<(StatusCode, &'static str)> for Failure {
    fn from((status, body): (StatusCode, &'static str)) -> Self {
        Self {
            status,
            body,
            json: false,
        }
    }
}

impl axum::response::IntoResponse for Failure {
    fn into_response(self) -> axum::response::Response {
        if self.json {
            (self.status, Json(serde_json::json!({ "error": self.body }))).into_response()
        } else {
            (self.status, self.body).into_response()
        }
    }
}

/// Validate backend service authority without creating or impersonating an account.
/// The surrounding app-id gate binds admission to this configured application.
pub(super) async fn admit_backend(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Result<StatusCode, Failure> {
    crate::middleware::auth::validate_backend_secret(
        headers
            .get("x-jazz-backend-secret")
            .and_then(|value| value.to_str().ok()),
        &state.auth_config,
    )
    .map_err(Failure::from)?;
    Ok(StatusCode::NO_CONTENT)
}

/// What this core supports that the app's backend needs to know before it
/// relies on it, asked with the backend secret. An older core answers 404,
/// which a backend reads as none of these:
///
/// - `localFirstFounding`: a browser's device account, whose proof is signed
///   for the endpoint, founds under this app's id when the backend states
///   that id as the prelude's `local_first_founding`.
pub(super) async fn backend_features(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, Failure> {
    crate::middleware::auth::validate_backend_secret(
        headers
            .get("x-jazz-backend-secret")
            .and_then(|value| value.to_str().ok()),
        &state.auth_config,
    )
    .map_err(Failure::from)?;
    Ok(Json(crate::portable::admission::backend_features()))
}

/// The app's backend, vouching for the identities it names: its admin
/// secret, or the backend secret a backend client holds (a backend client may
/// already act as any user on its sockets, so naming the user's account here
/// grants it nothing more). Linking and revoking stay admin-only.
fn validate_vouching_backend(headers: &HeaderMap, state: &ServerState) -> Result<(), Failure> {
    match super::http::admin_secret_header(headers) {
        Some(admin) => {
            crate::middleware::auth::validate_admin_secret(Some(admin), &state.auth_config)
        }
        None => crate::middleware::auth::validate_backend_secret(
            headers
                .get("x-jazz-backend-secret")
                .and_then(|value| value.to_str().ok()),
            &state.auth_config,
        ),
    }
    .map_err(Failure::from)
}

fn owner(state: &ServerState) -> Result<&crate::server::accounts::AccountRegistryOwner, Failure> {
    state.accounts.as_ref().ok_or(Failure::from((
        StatusCode::SERVICE_UNAVAILABLE,
        "account operation requires the core authority",
    )))
}

/// A refusal decided in [`crate::portable::accounts`], as axum answers it.
fn fail(failure: RouteFailure) -> Failure {
    Failure {
        status: StatusCode::from_u16(failure.status).expect("an account route status"),
        body: failure.body,
        json: failure.json,
    }
}

/// The stage ([`crate::portable::device_account_keys::admits`]) for a forwarded proof.
async fn require_stage(
    state: &ServerState,
    principal: &Principal,
    named: Option<&str>,
) -> Result<(), Failure> {
    let mechanism = accounts::proof_mechanism(named).map_err(fail)?;
    let stage = async || owner(state)?.classical_keys().await.map_err(failure);
    let published = async || {
        let key = owner(state)?.device_account_key(principal.subject.clone());
        Ok::<_, Failure>(key.await.map_err(failure)?.is_some())
    };
    if device_account_keys::admits(principal, mechanism, stage, published).await? {
        Ok(())
    } else {
        Err(fail(accounts::POST_QUANTUM_REFUSAL))
    }
}

/// `publish-device-account-key`: the core verifies the publish itself.
pub(super) async fn publish_device_account_key_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(publish): Json<DeviceAccountKeyPublish>,
) -> Result<Json<accounts::PublishDeviceAccountKeyResponse>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    let app = *state.app_id.uuid();
    let verified = accounts::verify_publish(&publish, app, state.auth_config.clock.now_seconds())
        .map_err(fail)?;
    let outcome = owner(&state)?.publish_device_account_key(verified).await;
    accounts::publish_answer(outcome).map(Json).map_err(fail)
}

/// `device-account-key`: never changes once written, so a backend may cache it.
pub(super) async fn device_account_key_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<accounts::DeviceAccountKeyRequest>,
) -> Result<Json<device_account_keys::PublishedKey>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    owner(&state)?
        .device_account_key(request.subject)
        .await
        .map_err(failure)?
        .map(Json)
        .ok_or(Failure {
            status: StatusCode::NOT_FOUND,
            body: "device_account_key_not_found",
            json: true,
        })
}

/// `device-account-keys`.
pub(super) async fn device_account_keys_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(accounts::DeviceAccountKeysRequest {}): Json<accounts::DeviceAccountKeysRequest>,
) -> Result<Json<device_account_keys::KeyCounts>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    owner(&state)?
        .device_account_key_counts()
        .await
        .map(Json)
        .map_err(failure)
}

/// `device-account-settings`: admin secret only.
pub(super) async fn device_account_settings_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<accounts::DeviceAccountSettingsRequest>,
) -> Result<Json<accounts::DeviceAccountSettings>, Failure> {
    crate::middleware::auth::validate_admin_secret(
        super::http::admin_secret_header(&headers),
        &state.auth_config,
    )?;
    let owner = owner(&state)?;
    if let Some(stage) = request.classical_keys {
        owner
            .set_classical_keys(stage, request.allow_lowering)
            .await
            .map_err(failure)?;
    }
    Ok(Json(accounts::DeviceAccountSettings {
        classical_keys: owner.classical_keys().await.map_err(failure)?,
    }))
}

/// `encryption-settings`: admin secret only. A set that moves the stage
/// wakes the runtime, so its clients are told on its next tick. A lower
/// stage only with `allowLowering`.
pub(super) async fn encryption_settings_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<accounts::EncryptionSettingsRequest>,
) -> Result<Json<accounts::EncryptionSettingsAnswer>, Failure> {
    crate::middleware::auth::validate_admin_secret(
        super::http::admin_secret_header(&headers),
        &state.auth_config,
    )?;
    let settings = owner(&state)?
        .encryption_settings(request.classical_keys, request.allow_lowering)
        .await
        .map_err(failure)?;
    if let (Some(_), Some(runtime)) = (request.classical_keys, state.runtime()) {
        let _ = runtime.queue_tick();
    }
    Ok(Json(accounts::EncryptionSettingsAnswer {
        classical_keys: settings.classical_keys,
    }))
}

/// `encryption-key-counts`.
pub(super) async fn encryption_key_counts_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<accounts::EncryptionKeyCountsRequest>,
) -> Result<Json<crate::portable::encryption_settings::EncryptionKeyCounts>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    owner(&state)?
        .encryption_key_counts(state.app_id.uuid().to_string(), request.environment)
        .await
        .map(Json)
        .map_err(failure)
}

fn failure(error: RegistryError) -> Failure {
    fail(registry_failure(error))
}

/// Read-only administrative lookup;
/// service authority can resolve an assignment but cannot create or link one.
pub(super) async fn resolve_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<IdentityRequest>,
) -> Result<Json<AccountResponse>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    require_stage(
        &state,
        &request.identity,
        request.proof_mechanism.as_deref(),
    )
    .await?;
    let assignment = owner(&state)?
        .login(request.identity.clone())
        .await
        .map_err(failure)?;
    Ok(response(request.identity, assignment))
}

/// The app's backend vouches for this identity (`createJazz` in front of a
/// remote core): its own auth verified the user, so the core resolves the
/// assignment or creates the account, as `login-or-register` would for that
/// user's own credential.
pub(super) async fn login_or_register_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<IdentityRequest>,
) -> Result<Json<AccountResponse>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    // The stage before the identity's kind, as the portable route orders
    // them: an Ed25519-only device account the stage refuses is told 426.
    require_stage(
        &state,
        &request.identity,
        request.proof_mechanism.as_deref(),
    )
    .await?;
    accounts::require_external_identity(&request.identity).map_err(fail)?;
    let assignment = owner(&state)?
        .login_or_register(request.identity.clone())
        .await
        .map_err(failure)?;
    Ok(response(request.identity, assignment))
}

/// [`crate::portable::accounts::refuse_foreign_founding`] for this server:
/// whether the runtime's app encrypts is asked only for a foreign namespace.
async fn refuse_foreign_founding(state: &ServerState, app: uuid::Uuid) -> Result<(), &'static str> {
    let encrypts = if app == *state.app_id.uuid() {
        false
    } else {
        match state.runtime() {
            Some(runtime) => accounts::encrypts_or_unknown(runtime.encrypts().await),
            None => false,
        }
    };
    crate::portable::accounts::refuse_foreign_founding(*state.app_id.uuid(), app, || encrypts)
}

/// The app's backend vouches for a local-first guest
/// ([`FoundDeviceAccountRequest`]).
pub(super) async fn found_device_account_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<FoundDeviceAccountRequest>,
) -> Result<Json<AccountResponse>, Failure> {
    validate_vouching_backend(&headers, &state)?;
    accounts::require_device_account_identity(&request.identity).map_err(fail)?;
    require_stage(
        &state,
        &request.identity,
        request.proof_mechanism.as_deref(),
    )
    .await?;
    let registry = owner(&state)?;
    let app =
        accounts::founding_app(request.audience.as_deref(), *state.app_id.uuid()).map_err(fail)?;
    refuse_foreign_founding(&state, app)
        .await
        .map_err(|reason| Failure::from((StatusCode::BAD_REQUEST, reason)))?;
    let result = registry
        .execute(AccountCommand::FoundDeviceAccount {
            principal: request.identity.clone(),
            app,
        })
        .await
        .map_err(failure)?;
    let stage = registry.device_account_stage().await.map_err(failure)?;
    Ok(Json(
        AccountResponse::new(request.identity, accounts::assignment_of(result)).with_stage(stage),
    ))
}

/// The app's backend vouches for both identities: link `to` to the account
/// `from` uses, in the same request-and-accept steps the two users' own
/// credentials would take.
pub(super) async fn link_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<LinkRequest>,
) -> Result<Json<AccountResponse>, Failure> {
    crate::middleware::auth::validate_admin_secret(
        super::http::admin_secret_header(&headers),
        &state.auth_config,
    )?;
    accounts::require_external_identity(&request.to).map_err(fail)?;
    require_stage(&state, &request.from, request.proof_mechanism.as_deref()).await?;
    let registry = owner(&state)?;
    // `from` names an account that already exists (a user the backend signed
    // in, or a device account founded from its own key proof): linking
    // never creates it.
    registry
        .login(request.from.clone())
        .await
        .map_err(failure)?;
    let now = state.auth_config.clock.now_seconds();
    let steps = accounts::link_steps(&request, now, Uuid::new_v4).map_err(fail)?;
    registry.execute(steps.request).await.map_err(failure)?;
    let result = registry.execute(steps.accept).await.map_err(failure)?;
    Ok(response(request.to, accounts::assignment_of(result)))
}

/// The app's backend vouches for `approver`, an identity of the account, and
/// revokes `target`, another of its identities, as the approver's own
/// credential would (`createJazz` revokes a device account's key once it
/// links to a signed-in user, when the app asks for that). The assignment
/// stays: the target can no longer sign in, and is never reassigned.
pub(super) async fn revoke_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<RevokeRequest>,
) -> Result<StatusCode, Failure> {
    crate::middleware::auth::validate_admin_secret(
        super::http::admin_secret_header(&headers),
        &state.auth_config,
    )?;
    owner(&state)?
        .execute(AccountCommand::Revoke {
            approver: request.approver,
            target: request.target,
        })
        .await
        .map_err(failure)?;
    Ok(StatusCode::NO_CONTENT)
}

/// The message a revoked session closes with. `createJazz` reads its prefix
/// to end the browser's session as refused by `jazz.revokeUser`.
pub(super) const SESSION_REVOKED: &str =
    "session revoked: jazz.revokeUser ended this user's sessions";

/// `jazz.revokeUser`: end the identity's sessions authenticated before
/// `revokedBefore`, on every backend instance. Each live session of the
/// user closes as revoked, and the core refuses those the backend states
/// later with an older `authenticatedAt`. The assignment is untouched: the
/// user signs in again as before.
pub(super) async fn revoke_sessions_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(request): Json<RevokeSessionsRequest>,
) -> Result<Json<RevokeSessionsResponse>, Failure> {
    crate::middleware::auth::validate_admin_secret(
        super::http::admin_secret_header(&headers),
        &state.auth_config,
    )?;
    let revoked_before = owner(&state)?
        .revoke_sessions(request.identity.clone(), request.revoked_before)
        .await
        .map_err(failure)?;
    Ok(Json(RevokeSessionsResponse {
        identity: request.identity,
        revoked_before,
    }))
}

/// The app's backend signing key (see
/// [`crate::portable::backend_signing_key`]), for the app's trusted backend
/// only: the admin secret, or a backend credential stating admin access.
/// Derived from a configured admin secret; otherwise the key kept in the
/// store, so it outlives this process either way.
pub(super) async fn backend_signing_key_for_admin(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> Result<impl axum::response::IntoResponse, Failure> {
    use crate::portable::backend_signing_key as signing;
    crate::middleware::auth::validate_admin_secret(
        super::http::admin_secret_header(&headers),
        &state.auth_config,
    )?;
    let key = match &state.backend_signing_secret {
        Some(secret) => signing::derived(secret, &state.app_id.to_string()),
        None => owner(&state)?
            .backend_signing_key()
            .await
            .map_err(failure)?,
    };
    Ok((
        [
            (axum::http::header::CONTENT_TYPE, "application/json"),
            (axum::http::header::CACHE_CONTROL, "no-store"),
        ],
        signing::body(&key),
    ))
}

pub(super) async fn published_device_account_key(
    state: &ServerState,
    subject: String,
) -> Result<Option<Vec<u8>>, AdmissionError> {
    let Some(registry) = &state.accounts else {
        return Err(AdmissionError::Unavailable);
    };
    Ok(registry
        .device_account_key(subject)
        .await
        .map_err(AdmissionError::from)?
        .and_then(|key| key.bytes()))
}

/// The stage, for a device-account guest's own proof.
pub(super) async fn admit_stage(
    state: &ServerState,
    principal: &Principal,
    composite: bool,
) -> Result<(), AdmissionError> {
    let mechanism = if composite {
        SignInMechanism::Composite
    } else {
        SignInMechanism::Ed25519
    };
    let stage = async || match &state.accounts {
        Some(registry) => Ok(registry.classical_keys().await?),
        None => Err(AdmissionError::Unavailable),
    };
    let published = async || {
        let key = published_device_account_key(state, principal.subject.clone());
        Ok::<_, AdmissionError>(key.await?.is_some())
    };
    if device_account_keys::admits(principal, mechanism, stage, published).await? {
        Ok(())
    } else {
        Err(AdmissionError::refused(
            crate::portable::guest::POST_QUANTUM_REFUSAL_MESSAGE,
            jazz::wire::WireErrorReason::PostQuantumRequired,
        ))
    }
}

/// The stage, for a device account's session the backend states, as
/// [`device_account_keys::stated_admits`] judges it.
pub(super) async fn admit_stated_device_account(
    state: &ServerState,
    principal: &Principal,
    vouched: bool,
) -> Result<(), AdmissionError> {
    let refusal = match admit_stage(state, principal, false).await {
        Err(
            refusal @ AdmissionError::Refused {
                reason: jazz::wire::WireErrorReason::PostQuantumRequired,
                ..
            },
        ) if vouched => refusal,
        judged => return judged,
    };
    let Some(registry) = &state.accounts else {
        return Err(AdmissionError::Unavailable);
    };
    let login = registry.login(principal.clone()).await;
    let published = async || {
        let key = published_device_account_key(state, principal.subject.clone());
        Ok::<_, AdmissionError>(key.await?.is_some())
    };
    if device_account_keys::vouchable(login, published).await? {
        Ok(())
    } else {
        Err(refusal)
    }
}

/// Authentication denial and temporary registry availability are different wire outcomes.
#[derive(Debug)]
pub(in crate::server) enum AdmissionError {
    Denied(String),
    /// The user's sessions were revoked after this one was authenticated:
    /// the backend asks its `authenticate` again.
    Revoked,
    /// A denial whose reason is known: the client is told it as a
    /// [`jazz::wire::WireErrorReason`] when it reads one, and by `message`
    /// otherwise.
    Refused {
        message: String,
        reason: jazz::wire::WireErrorReason,
    },
    Unavailable,
    AuthenticationUnavailable(String),
}
impl std::fmt::Display for AdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Denied(message) | Self::Refused { message, .. } => f.write_str(message),
            Self::Unavailable => f.write_str("account registry unavailable"),
            Self::Revoked => f.write_str(SESSION_REVOKED),
            Self::AuthenticationUnavailable(message) => f.write_str(message),
        }
    }
}
impl From<String> for AdmissionError {
    fn from(message: String) -> Self {
        Self::Denied(message)
    }
}
impl From<&str> for AdmissionError {
    fn from(message: &str) -> Self {
        Self::Denied(message.into())
    }
}
impl From<UnauthenticatedResponse> for AdmissionError {
    fn from(error: UnauthenticatedResponse) -> Self {
        match error.code {
            UnauthenticatedCode::Unavailable => Self::AuthenticationUnavailable(error.message),
            code => Self::Refused {
                // Clients that read no reason classify this text.
                message: serde_json::to_string(&error)
                    .unwrap_or_else(|_| "authentication failed".to_owned()),
                reason: match code {
                    UnauthenticatedCode::Expired => jazz::wire::WireErrorReason::Expired,
                    UnauthenticatedCode::Missing => jazz::wire::WireErrorReason::Missing,
                    UnauthenticatedCode::Disabled => jazz::wire::WireErrorReason::Disabled,
                    UnauthenticatedCode::Invalid | UnauthenticatedCode::Unavailable => {
                        jazz::wire::WireErrorReason::Invalid
                    }
                },
            },
        }
    }
}
impl From<RegistryError> for AdmissionError {
    fn from(error: RegistryError) -> Self {
        match error {
            RegistryError::Unavailable(_) => Self::Unavailable,
            RegistryError::Decision(error) => Self::Denied(error.to_string()),
        }
    }
}
impl AdmissionError {
    /// A denial naming why.
    pub(super) fn refused(message: impl Into<String>, reason: jazz::wire::WireErrorReason) -> Self {
        Self::Refused {
            message: message.into(),
            reason,
        }
    }

    pub(super) fn into_wire(self) -> jazz::wire::WireError {
        use jazz::wire::{WireError, WireErrorCode, WireRetry};
        match self {
            Self::Unavailable => {
                WireError::new(WireErrorCode::NotReady, WireRetry::Later, self.to_string())
            }
            Self::Denied(message) => {
                WireError::new(WireErrorCode::AuthFailed, WireRetry::Never, message)
            }
            Self::Revoked => WireError::new(
                WireErrorCode::AuthFailed,
                WireRetry::AfterAuth,
                SESSION_REVOKED,
            )
            .with_reason(jazz::wire::WireErrorReason::Revoked),
            Self::Refused { message, reason } => {
                WireError::new(WireErrorCode::AuthFailed, WireRetry::Never, message)
                    .with_reason(reason)
            }
            Self::AuthenticationUnavailable(message) => {
                WireError::new(WireErrorCode::NotReady, WireRetry::Later, message)
            }
        }
    }
}

pub(super) async fn resolve_assignment(
    state: &ServerState,
    principal: Principal,
) -> Result<AccountId, AdmissionError> {
    if let Some(registry) = &state.accounts {
        return registry
            .login(principal)
            .await
            .map(|value| value.account)
            .map_err(AdmissionError::from);
    }
    Err(AdmissionError::Unavailable)
}

/// Offline local founding becomes durable on the first authenticated
/// connection: what [`crate::portable::guest::founding_command`] runs for a
/// local-first guest, in the app id its backend states it was founded under
/// ([`crate::middleware::auth::DEVICE_ACCOUNT_FOUNDING_HEADER`]), or else
/// the namespace of the audience its proof was verified against (see
/// [`crate::middleware::auth::DEVICE_ACCOUNT_AUDIENCE_HEADER`]).
pub(in crate::server) async fn admit_local_founder(
    state: &ServerState,
    principal: &Principal,
    headers: &HeaderMap,
) -> Result<(), AdmissionError> {
    let audience = crate::middleware::auth::device_account_audience(
        headers,
        state.app_id,
        &state.auth_config,
    )?;
    let founding = crate::middleware::auth::device_account_founding(
        headers,
        &audience,
        state.app_id,
        &state.auth_config,
    )?;
    let Some(command) = crate::portable::guest::founding_command(principal, &founding) else {
        return Ok(());
    };
    refuse_foreign_founding(
        state,
        *crate::portable::accounts::device_account_founding_app(&founding).uuid(),
    )
    .await?;
    if let Some(registry) = &state.accounts {
        registry
            .execute(command)
            .await
            .map_err(AdmissionError::from)?;
        return Ok(());
    }
    Err(AdmissionError::Unavailable)
}
fn response(identity: Principal, assignment: Assignment) -> Json<AccountResponse> {
    Json(AccountResponse::new(identity, assignment))
}

#[cfg(all(test, feature = "embedded-server"))]
mod tests {
    use super::*;
    use crate::server::testing::JazzServer;

    /// A backend asks its core what it supports before it relies on it: on
    /// the backend secret only. (An older core has no such route: 404.)
    #[tokio::test]
    async fn backend_features_name_local_first_founding_to_the_backend_only() {
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let url = format!(
            "{}/apps/{}/backend/features",
            core.base_url(),
            core.app_id()
        );
        let answer = client
            .get(&url)
            .header("x-jazz-backend-secret", JazzServer::BACKEND_SECRET)
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), StatusCode::OK);
        assert_eq!(
            answer.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!({ "localFirstFounding": true })
        );
        for refused in [
            client.get(&url),
            client.get(&url).header("x-jazz-backend-secret", "wrong"),
        ] {
            assert_eq!(
                refused.send().await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
        }
        core.shutdown().await;
    }

    /// Concurrent first-device requests and a lost-response retry must resolve
    /// one immutable assignment at Core.
    #[tokio::test]
    async fn login_or_register_is_atomic_and_revocation_is_permanent() {
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let admin = format!("{}/apps/{}/admin/accounts", core.base_url(), core.app_id());
        let identity = serde_json::json!({ "issuer": "jazz:app:test", "subject": "new-account" });
        let url = format!("{admin}/login-or-register");
        let login = |client: reqwest::Client,
                     url: String,
                     secret: String,
                     identity: serde_json::Value| async move {
            client
                .post(url)
                .header("x-jazz-admin-secret", secret)
                .json(&serde_json::json!({ "identity": identity }))
                .send()
                .await
                .unwrap()
        };
        let mut requests = Vec::new();
        for _ in 0..16 {
            let request = login(
                client.clone(),
                url.clone(),
                core.admin_secret().to_owned(),
                identity.clone(),
            );
            requests.push(tokio::spawn(async move {
                let response = request.await;
                assert_eq!(response.status(), StatusCode::OK);
                response.json::<AccountResponse>().await.unwrap().account
            }));
        }
        let mut account = None;
        for request in requests {
            let resolved = request.await.unwrap();
            assert_eq!(*account.get_or_insert(resolved), resolved);
        }
        // The backend may have lost any preceding response: no request ID is
        // necessary to recover the immutable identity assignment.
        let retry = login(
            client.clone(),
            url.clone(),
            core.admin_secret().to_owned(),
            identity.clone(),
        )
        .await;
        assert_eq!(retry.status(), StatusCode::OK);
        assert_eq!(
            retry.json::<AccountResponse>().await.unwrap().account,
            account.unwrap()
        );
        let revoked = client
            .post(format!("{admin}/revoke"))
            .header("x-jazz-admin-secret", core.admin_secret())
            .json(&serde_json::json!({ "approver": identity, "target": identity }))
            .send()
            .await
            .unwrap();
        assert_eq!(revoked.status(), StatusCode::NO_CONTENT);
        for operation in ["login-or-register", "resolve"] {
            let denied = login(
                client.clone(),
                format!("{admin}/{operation}"),
                core.admin_secret().to_owned(),
                identity.clone(),
            )
            .await;
            assert_eq!(denied.status(), StatusCode::FORBIDDEN, "{operation}");
        }
        core.shutdown().await;
    }

    #[tokio::test]
    async fn a_backend_client_names_accounts_but_cannot_link_or_revoke() {
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let admin = format!("{}/apps/{}/admin/accounts", core.base_url(), core.app_id());
        let identity = serde_json::json!({ "issuer": "jazz:app:test", "subject": "user" });
        let other = serde_json::json!({ "issuer": "jazz:app:test", "subject": "other" });
        let post = |operation: &str, secret: &str, body: serde_json::Value| {
            client
                .post(format!("{admin}/{operation}"))
                .header("x-jazz-backend-secret", secret)
                .json(&body)
                .send()
        };
        let resolve = post(
            "resolve",
            core.backend_secret(),
            serde_json::json!({ "identity": identity }),
        )
        .await
        .unwrap();
        assert_eq!(resolve.status(), StatusCode::NOT_FOUND);
        let registered = post(
            "login-or-register",
            core.backend_secret(),
            serde_json::json!({ "identity": identity }),
        )
        .await
        .unwrap();
        assert_eq!(registered.status(), StatusCode::OK);
        let account = registered.json::<AccountResponse>().await.unwrap().account;
        let resolved = post(
            "resolve",
            core.backend_secret(),
            serde_json::json!({ "identity": identity }),
        )
        .await
        .unwrap();
        assert_eq!(
            resolved.json::<AccountResponse>().await.unwrap().account,
            account
        );
        let wrong = post(
            "login-or-register",
            "not-the-secret",
            serde_json::json!({ "identity": identity }),
        )
        .await
        .unwrap();
        assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
        let link = post(
            "link",
            core.backend_secret(),
            serde_json::json!({ "from": identity, "to": other }),
        )
        .await
        .unwrap();
        assert_eq!(link.status(), StatusCode::UNAUTHORIZED);
        let revoke = post(
            "revoke",
            core.backend_secret(),
            serde_json::json!({ "approver": identity, "target": identity }),
        )
        .await
        .unwrap();
        assert_eq!(revoke.status(), StatusCode::UNAUTHORIZED);
        core.shutdown().await;
    }

    #[tokio::test]
    async fn admin_vouched_login_or_register_and_link_share_one_account() {
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let admin = format!("{}/apps/{}/admin/accounts", core.base_url(), core.app_id());
        let identity =
            |subject: &str| serde_json::json!({ "issuer": "jazz:app:test", "subject": subject });
        let denied = client
            .post(format!("{admin}/login-or-register"))
            .json(&serde_json::json!({ "identity": identity("guest") }))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
        let guest = client
            .post(format!("{admin}/login-or-register"))
            .header("x-jazz-admin-secret", core.admin_secret())
            .json(&serde_json::json!({ "identity": identity("guest") }))
            .send()
            .await
            .unwrap();
        assert_eq!(guest.status(), StatusCode::OK);
        let guest = guest.json::<AccountResponse>().await.unwrap().account;
        let linked = client
            .post(format!("{admin}/link"))
            .header("x-jazz-admin-secret", core.admin_secret())
            .json(&serde_json::json!({ "from": identity("guest"), "to": identity("alice") }))
            .send()
            .await
            .unwrap();
        assert_eq!(linked.status(), StatusCode::OK);
        assert_eq!(
            linked.json::<AccountResponse>().await.unwrap().account,
            guest
        );
        let alice = client
            .post(format!("{admin}/login-or-register"))
            .header("x-jazz-admin-secret", core.admin_secret())
            .json(&serde_json::json!({ "identity": identity("alice") }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            alice.json::<AccountResponse>().await.unwrap().account,
            guest
        );
        let link = |from: &str, to: &str| {
            client
                .post(format!("{admin}/link"))
                .header("x-jazz-admin-secret", core.admin_secret())
                .json(&serde_json::json!({ "from": identity(from), "to": identity(to) }))
                .send()
        };
        // Linking never creates `from`.
        assert_eq!(
            link("nobody", "carol").await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        // `to` already has an account (bob's own): no merge.
        let bob = client
            .post(format!("{admin}/login-or-register"))
            .header("x-jazz-admin-secret", core.admin_secret())
            .json(&serde_json::json!({ "identity": identity("bob") }))
            .send()
            .await
            .unwrap();
        assert_eq!(bob.status(), StatusCode::OK);
        assert_eq!(
            link("guest", "bob").await.unwrap().status(),
            StatusCode::CONFLICT
        );
        core.shutdown().await;
    }

    /// A guest linked on the backend's word: the backend founds the guest
    /// and links it with the nonce of the challenge the guest signed, and a
    /// second link with that nonce is refused, whoever it names.
    #[tokio::test]
    async fn admin_link_nonce_is_single_use() {
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let admin = format!("{}/apps/{}/admin/accounts", core.base_url(), core.app_id());
        let user =
            |subject: &str| serde_json::json!({ "issuer": "jazz:app:test", "subject": subject });
        let guest = serde_json::json!({
            "issuer": jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            "subject": "6f9619ff-8b86-5011-b42d-00c04fc964ff",
        });
        let post = |path: &str, body: serde_json::Value, secret: Option<&str>| {
            let mut request = client.post(format!("{admin}/{path}")).json(&body);
            if let Some(secret) = secret {
                request = request.header("x-jazz-admin-secret", secret);
            }
            request.send()
        };
        let secret = Some(core.admin_secret());

        // Founding needs the admin secret, and only founds device accounts.
        let denied = post(
            "found-local-first",
            serde_json::json!({ "identity": guest }),
            None,
        );
        assert_eq!(denied.await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let external = post(
            "found-local-first",
            serde_json::json!({ "identity": user("alice") }),
            secret,
        );
        assert_eq!(external.await.unwrap().status(), StatusCode::BAD_REQUEST);
        let founded = post(
            "found-local-first",
            serde_json::json!({ "identity": guest }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(founded.status(), StatusCode::OK);
        let guest_account = founded.json::<AccountResponse>().await.unwrap().account;
        // Founding is deterministic and repeatable.
        let again = post(
            "found-local-first",
            serde_json::json!({ "identity": guest }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(
            again.json::<AccountResponse>().await.unwrap().account,
            guest_account
        );

        let nonce = Uuid::new_v4();
        let linked = post(
            "link",
            serde_json::json!({ "from": guest, "to": user("alice"), "nonce": nonce }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(linked.status(), StatusCode::OK);
        assert_eq!(
            linked.json::<AccountResponse>().await.unwrap().account,
            guest_account
        );
        // The same nonce again, for another user: refused, nothing linked.
        let replayed = post(
            "link",
            serde_json::json!({ "from": guest, "to": user("mallory"), "nonce": nonce }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(replayed.status(), StatusCode::BAD_REQUEST);
        let mallory = post(
            "resolve",
            serde_json::json!({ "identity": user("mallory") }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(mallory.status(), StatusCode::NOT_FOUND);

        // The backend may retire the guest's key once it linked: the user
        // signs in, the guest no longer does, and founding can't revive it.
        let unvouched = post(
            "revoke",
            serde_json::json!({ "approver": user("alice"), "target": guest }),
            None,
        );
        assert_eq!(unvouched.await.unwrap().status(), StatusCode::UNAUTHORIZED);
        let revoked = post(
            "revoke",
            serde_json::json!({ "approver": user("alice"), "target": guest }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(revoked.status(), StatusCode::NO_CONTENT);
        let guest_login = post("resolve", serde_json::json!({ "identity": guest }), secret)
            .await
            .unwrap();
        assert_eq!(guest_login.status(), StatusCode::FORBIDDEN);
        let refounded = post(
            "found-local-first",
            serde_json::json!({ "identity": guest }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(refounded.status(), StatusCode::FORBIDDEN);
        let alice = post(
            "resolve",
            serde_json::json!({ "identity": user("alice") }),
            secret,
        )
        .await
        .unwrap();
        assert_eq!(alice.status(), StatusCode::OK);
        core.shutdown().await;
    }

    /// A link nonce stays used across a core restart.
    #[tokio::test]
    async fn admin_link_nonce_stays_used_after_a_restart() {
        let dir = tempfile::tempdir().expect("data dir");
        let app_id = jazz::tools::AppId::random();
        let start = || {
            JazzServer::builder()
                .with_app_id(app_id)
                .with_data_dir(dir.path().to_path_buf())
                .with_persistent_storage()
                .start()
        };
        let user =
            |subject: &str| serde_json::json!({ "issuer": "jazz:app:test", "subject": subject });
        let guest = serde_json::json!({
            "issuer": jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            "subject": "6f9619ff-8b86-5011-b42d-00c04fc964ff",
        });
        let nonce = Uuid::new_v4();
        let client = crate::http_client();
        let post = |core: &JazzServer, path: &str, body: serde_json::Value| {
            client
                .post(format!(
                    "{}/apps/{}/admin/accounts/{path}",
                    core.base_url(),
                    core.app_id()
                ))
                .header("x-jazz-admin-secret", core.admin_secret())
                .json(&body)
                .send()
        };

        let core = start().await.expect("start test server");
        let founded = post(
            &core,
            "found-local-first",
            serde_json::json!({ "identity": guest }),
        );
        assert_eq!(founded.await.unwrap().status(), StatusCode::OK);
        let linked = post(
            &core,
            "link",
            serde_json::json!({ "from": guest, "to": user("alice"), "nonce": nonce }),
        );
        assert_eq!(linked.await.unwrap().status(), StatusCode::OK);
        core.shutdown().await;

        let core = start().await.expect("restart test server");
        let replayed = post(
            &core,
            "link",
            serde_json::json!({ "from": guest, "to": user("mallory"), "nonce": nonce }),
        )
        .await
        .unwrap();
        assert_eq!(replayed.status(), StatusCode::BAD_REQUEST);
        let mallory = post(
            &core,
            "resolve",
            serde_json::json!({ "identity": user("mallory") }),
        );
        assert_eq!(mallory.await.unwrap().status(), StatusCode::NOT_FOUND);
        core.shutdown().await;
    }

    /// The native core's key commands, through its registry owner: the stage
    /// set with the admin secret (not the backend secret), publish (same key
    /// again: the same account), lookup, count; and a forwarded sign-in with
    /// no `proofMechanism` is Ed25519, so under "unpublished-only" a published
    /// identity's is refused with 426.
    #[tokio::test]
    async fn device_account_key_commands_and_the_stage_on_a_native_core() {
        use jazz::tools::identity::{DEVICE_ACCOUNT_ISSUER, derive_user_id};
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let admin = format!("{}/apps/{}/admin/accounts", core.base_url(), core.app_id());
        let post = |operation: &str, body: serde_json::Value| {
            client
                .post(format!("{admin}/{operation}"))
                .header("x-jazz-backend-secret", JazzServer::BACKEND_SECRET)
                .json(&body)
                .send()
        };
        let stage = serde_json::json!({ "classicalKeys": "unpublished-only" });
        let by_backend = post("device-account-settings", stage.clone())
            .await
            .unwrap();
        assert_eq!(by_backend.status(), StatusCode::UNAUTHORIZED);
        let by_admin = client
            .post(format!("{admin}/device-account-settings"))
            .header("x-jazz-admin-secret", JazzServer::ADMIN_SECRET)
            .json(&stage)
            .send()
            .await
            .unwrap();
        assert_eq!(by_admin.status(), StatusCode::OK);
        assert_eq!(by_admin.json::<serde_json::Value>().await.unwrap(), stage);
        let seed = [11u8; 32];
        let subject = derive_user_id(&seed).to_string();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let body = serde_json::to_value(
            jazz::tools::identity::sign_device_account_key_publish(
                &seed,
                &core.app_id().to_string(),
                now,
            )
            .unwrap(),
        )
        .unwrap();
        let first = post("publish-device-account-key", body.clone())
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let first: serde_json::Value = first.json().await.unwrap();
        assert_eq!(first["published"], true);
        let again: serde_json::Value = post("publish-device-account-key", body.clone())
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(again["account"], first["account"]);
        // A publish founds nothing; the device's composite sign-in does.
        assert_eq!(first["account"], serde_json::Value::Null);
        let founded = post(
            "found-local-first",
            serde_json::json!({
                "identity": { "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject },
                "proofMechanism": "jazz.sign.mldsa65-ed25519/1",
            }),
        )
        .await
        .unwrap();
        assert_eq!(founded.status(), StatusCode::OK);

        let key: serde_json::Value = post(
            "device-account-key",
            serde_json::json!({ "subject": subject }),
        )
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
        assert_eq!(key["publicKey"], body["publicKey"]);
        let missing = post(
            "device-account-key",
            serde_json::json!({ "subject": "nobody" }),
        )
        .await
        .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        let counts: serde_json::Value = post("device-account-keys", serde_json::json!({}))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            counts,
            serde_json::json!({
                "total": 1, "published": 1, "unpublished": 0,
                "classicalKeys": "unpublished-only",
            })
        );

        let identity = serde_json::json!({ "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject });
        let refused = post("resolve", serde_json::json!({ "identity": identity }))
            .await
            .unwrap();
        assert_eq!(refused.status().as_u16(), 426);
        assert_eq!(
            refused.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!({ "error": "post_quantum_required" })
        );
        let composite = post(
            "resolve",
            serde_json::json!({
                "identity": identity,
                "proofMechanism": "jazz.sign.mldsa65-ed25519/1",
            }),
        )
        .await
        .unwrap();
        assert_eq!(composite.status(), StatusCode::OK);
        core.shutdown().await;
    }

    /// The native routes stage a forwarded device-account proof as the
    /// portable ones do: under `refuse`, an Ed25519-only `login-or-register`,
    /// `link` (its `from`) and `found-local-first` are 426, and a composite
    /// one gets past the stage. A publish for another app, or whose key
    /// splices another ML-DSA-65 half beside the account's Ed25519 half, is
    /// 400 and stores nothing.
    #[tokio::test]
    async fn native_routes_stage_device_account_proofs_and_check_publishes() {
        use base64::Engine as _;
        use jazz::tools::identity::{
            DEVICE_ACCOUNT_ISSUER, derive_composite_public_key, derive_user_id,
            sign_device_account_key_publish,
        };
        let core = JazzServer::start().await.expect("start test server");
        let client = crate::http_client();
        let admin = format!("{}/apps/{}/admin/accounts", core.base_url(), core.app_id());
        let post = |operation: &str, body: serde_json::Value| {
            client
                .post(format!("{admin}/{operation}"))
                .header("x-jazz-admin-secret", JazzServer::ADMIN_SECRET)
                .json(&body)
                .send()
        };
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let seed = [23u8; 32];
        let honest =
            sign_device_account_key_publish(&seed, &core.app_id().to_string(), now).unwrap();

        // Another app's publish, and a spliced key under the honest signature.
        let foreign =
            sign_device_account_key_publish(&seed, "0b9a5c1e-3f0e-4e6c-8a37-2d1f5b7c9e01", now)
                .unwrap();
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let mut spliced = derive_composite_public_key(&[24u8; 32]);
        let own = b64.decode(&honest.public_key).unwrap();
        let ed_half = own.len() - 32;
        spliced[ed_half..].copy_from_slice(&own[ed_half..]);
        let mut spliced_body = serde_json::to_value(&honest).unwrap();
        spliced_body["publicKey"] = serde_json::json!(b64.encode(&spliced));
        for (name, body) in [
            ("another app", serde_json::to_value(&foreign).unwrap()),
            ("spliced key", spliced_body),
        ] {
            let refused = post("publish-device-account-key", body).await.unwrap();
            assert_eq!(refused.status(), StatusCode::BAD_REQUEST, "{name}");
            assert_eq!(
                refused.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({ "error": "invalid_device_account_key_publish" }),
                "{name}"
            );
        }
        let subject = derive_user_id(&seed).to_string();
        let lookup = post(
            "device-account-key",
            serde_json::json!({ "subject": subject }),
        )
        .await
        .unwrap();
        assert_eq!(lookup.status(), StatusCode::NOT_FOUND, "nothing was stored");

        let published = post(
            "publish-device-account-key",
            serde_json::to_value(&honest).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(published.status(), StatusCode::OK);
        let set = post(
            "device-account-settings",
            serde_json::json!({ "classicalKeys": "refuse" }),
        )
        .await
        .unwrap();
        assert_eq!(set.status(), StatusCode::OK);

        let device = serde_json::json!({ "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject });
        let user = serde_json::json!({ "issuer": "https://idp.example", "subject": "alice" });
        for (route, mut body, past_stage) in [
            (
                "login-or-register",
                serde_json::json!({ "identity": device }),
                400,
            ),
            (
                "found-local-first",
                serde_json::json!({ "identity": device }),
                200,
            ),
            (
                "link",
                serde_json::json!({ "from": device, "to": user }),
                200,
            ),
        ] {
            let ed25519 = post(route, body.clone()).await.unwrap();
            assert_eq!(ed25519.status().as_u16(), 426, "{route} Ed25519");
            assert_eq!(
                ed25519.json::<serde_json::Value>().await.unwrap(),
                serde_json::json!({ "error": "post_quantum_required" }),
                "{route}"
            );
            body["proofMechanism"] = serde_json::json!("jazz.sign.mldsa65-ed25519/1");
            let staged = post(route, body).await.unwrap();
            assert_eq!(staged.status().as_u16(), past_stage, "{route} composite");
        }
        core.shutdown().await;
    }

    /// An account command to `core`, with `secret` as the given header.
    async fn command(
        core: &JazzServer,
        operation: &str,
        (header, secret): (&str, &str),
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let answer = crate::http_client()
            .post(format!(
                "{}/apps/{}/admin/accounts/{operation}",
                core.base_url(),
                core.app_id()
            ))
            .header(header, secret)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = answer.status();
        (
            status,
            answer.json().await.unwrap_or(serde_json::Value::Null),
        )
    }

    const ADMIN: (&str, &str) = ("x-jazz-admin-secret", JazzServer::ADMIN_SECRET);
    const BACKEND: (&str, &str) = ("x-jazz-backend-secret", JazzServer::BACKEND_SECRET);

    /// An app that encrypts one column: its schema with Jazz's system
    /// tables and its permissions, and its encryption declarations.
    fn encrypted_app() -> (
        jazz::tools::public_schema::Schema,
        jazz::tools::deployment::artifact::DeclaredEncryption,
    ) {
        const APP: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.app.v1.json",
        "tables": {
            "projects": { "columns": { "name": "string", "ownerId": "uuid" } },
            "tasks": {
                "columns": { "projectId": "uuid", "title": "bytes" },
                "relations": { "project": { "rel": "projects", "column": "projectId" } },
                "encryption": { "space": "projectId", "scope": "projects",
                    "columns": { "title": "string" } }
            }
        } }"#;
        const PERMISSIONS: &str = r#"{ "$schema": "https://jazz.tools/schemas/jazz.permissions.v1.json",
        "tables": {
            "projects": {
                "read": "exists __e2ee_members(scopeId = table_id('projects'), identifier = this.id, accountId = session.user)",
                "insert": "$createdBy.account = session.user",
                "update": "ownerId = session.user"
            },
            "tasks": { "read": "allowedTo.read(project)", "insert": "allowedTo.update(project)" }
        } }"#;
        let app = jazz::tools::deployment::artifact::load(APP.as_bytes(), PERMISSIONS.as_bytes())
            .unwrap_or_else(|error| panic!("{error}"));
        let mut source = app.current_schema().clone();
        for (table, policies) in app.permissions() {
            source.get_mut(table).unwrap().policies = policies.clone();
        }
        (source, app.encryption().clone())
    }

    /// The app's backend sets `encryption.classicalKeys` with its admin
    /// secret (never the backend secret) through `encryption-settings`;
    /// `{}` reads it back without its cuts, a body naming anything else is
    /// refused, and it is kept apart from the device-account setting. A core
    /// with no schema counts no devices.
    #[tokio::test]
    async fn encryption_settings_round_trip_on_a_native_core() {
        let core = JazzServer::start().await.expect("start test server");
        let accept = serde_json::json!({ "classicalKeys": "accept" });
        let unpublished = serde_json::json!({ "classicalKeys": "unpublished-only" });
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, serde_json::json!({})).await,
            (StatusCode::OK, accept.clone())
        );
        let (status, _) = command(&core, "encryption-settings", BACKEND, unpublished.clone()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        for refused in [
            serde_json::json!({ "classicalKeys": "refuse", "unpublishedFrom": 0 }),
            serde_json::json!({ "classicalKeys": "sometimes" }),
        ] {
            let (status, _) = command(&core, "encryption-settings", ADMIN, refused).await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        }
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, unpublished.clone()).await,
            (StatusCode::OK, unpublished.clone())
        );
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, serde_json::json!({})).await,
            (StatusCode::OK, unpublished.clone())
        );
        assert_eq!(
            command(
                &core,
                "device-account-settings",
                ADMIN,
                serde_json::json!({})
            )
            .await,
            (StatusCode::OK, accept)
        );
        assert_eq!(
            command(
                &core,
                "encryption-key-counts",
                BACKEND,
                serde_json::json!({ "environment": "dev" })
            )
            .await,
            (
                StatusCode::OK,
                serde_json::json!({
                    "total": 0, "published": 0, "unpublished": 0, "unverified": 0,
                    "classicalKeys": "unpublished-only",
                })
            )
        );
        let (status, _) = command(
            &core,
            "encryption-key-counts",
            BACKEND,
            serde_json::json!({ "devices": true }),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        core.shutdown().await;
    }

    /// Contract: `encryption-key-counts` counts only devices an account
    /// admitted, and only key rows that verify: rows for a device no root or
    /// approval names count nothing, however many commitments they carry.
    /// The client tests count real accounts' devices
    /// (`jazz-e2ee-client/tests/post_quantum.rs`).
    ///
    /// ```text
    /// alice's device: key row only ──────────────────────► not counted
    /// bob's device:   key row + wrap + sign commitments ─► not counted (no account admitted it)
    /// ```
    #[tokio::test]
    async fn encryption_key_counts_count_only_admitted_devices() {
        use jazz::records::Value;
        use jazz::tools::deployment::artifact::system_tables::{COMMITMENTS, DEVICE_KEYS};
        use std::collections::BTreeMap;

        let (source, encryption) = encrypted_app();
        let core = JazzServer::builder()
            .with_schema(source)
            .with_encryption(encryption)
            .start()
            .await
            .expect("start an encrypted app");
        let counts = async || {
            command(
                &core,
                "encryption-key-counts",
                BACKEND,
                serde_json::json!({ "environment": "dev" }),
            )
            .await
        };
        let none = |stage: &str| {
            (
                StatusCode::OK,
                serde_json::json!({
                    "total": 0, "published": 0, "unpublished": 0, "unverified": 0,
                    "classicalKeys": stage,
                }),
            )
        };
        // Provisional until the first E2EE row (E2EE §2.13 "Default stage").
        assert_eq!(counts().await, none("accept"));

        let runtime = core.server_state().runtime().unwrap();
        let insert = async |table: &'static str, cells: Vec<(&'static str, Value)>| {
            runtime
                .with_db_for_test(move |db| {
                    let cells: BTreeMap<String, Value> = cells
                        .into_iter()
                        .map(|(name, value)| (name.to_owned(), value))
                        .collect();
                    jazz::db::block_on(db.insert(table, cells, Default::default()))
                        .map(|_| ())
                        .map_err(|error| error.to_string())
                })
                .await
                .unwrap();
        };
        let key = |device: uuid::Uuid| {
            vec![
                ("deviceId", Value::Uuid(device)),
                ("publicKey", Value::Bytes(vec![1; 32])),
                ("mechanism", Value::String("jazz.wrap.x25519".to_owned())),
                ("version", Value::I64(1)),
                ("signingPublicKey", Value::Bytes(vec![2; 32])),
                (
                    "signingMechanism",
                    Value::String("jazz.sign.ed25519".to_owned()),
                ),
                ("signingVersion", Value::I64(1)),
            ]
        };
        let commitment = |device: uuid::Uuid, mechanism: &str| {
            vec![
                ("accountId", Value::Uuid(uuid::Uuid::new_v4())),
                ("subjectKind", Value::String("device".to_owned())),
                ("subjectId", Value::Uuid(device)),
                ("mechanism", Value::String(mechanism.to_owned())),
                ("version", Value::I64(1)),
                ("commitment", Value::Bytes(vec![3; 32])),
                ("signature", Value::Bytes(vec![4; 64])),
            ]
        };
        let (alice, bob) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        insert(DEVICE_KEYS, key(alice)).await;
        runtime.tick_for_test().await;
        assert_eq!(
            counts().await,
            none("refuse"),
            "the first E2EE row locks the stage; no account admitted the device"
        );
        insert(DEVICE_KEYS, key(bob)).await;
        insert(COMMITMENTS, commitment(bob, "jazz.wrap.hpke-xwing")).await;
        insert(COMMITMENTS, commitment(bob, "jazz.sign.mldsa65-ed25519")).await;
        assert_eq!(
            counts().await,
            none("refuse"),
            "no account admitted either device"
        );
        core.shutdown().await;
    }

    /// The settings `core` stores, read from its own store.
    async fn stored_settings(
        core: &JazzServer,
    ) -> crate::portable::encryption_settings::EncryptionSettings {
        core.server_state()
            .runtime()
            .unwrap()
            .with_db_for_test(|db| {
                jazz::db::block_on(db.host_write("test_read", async |conn| {
                    crate::portable::encryption_settings::read(conn).await
                }))
                .map_err(|error| error.to_string())
            })
            .await
            .unwrap()
    }

    /// The stage `core` tells its clients.
    async fn told_stage(core: &JazzServer) -> Option<jazz::protocol::EncryptionStage> {
        core.server_state()
            .runtime()
            .unwrap()
            .with_db_for_test(|db| Ok(db.encryption_stage()))
            .await
            .unwrap()
    }

    /// Whether `core` serves a client whose link cannot read the stage.
    async fn admits_older_clients(core: &JazzServer) -> bool {
        let older = jazz::wire::FEATURE_TYPED_ERROR_REASON;
        core.server_state()
            .runtime()
            .unwrap()
            .admits_link_for_test(older)
            .await
            .unwrap()
    }

    /// Insert a device key row, so the app holds E2EE data.
    async fn insert_device_key(core: &JazzServer) {
        use jazz::records::Value;
        use jazz::tools::deployment::artifact::system_tables::DEVICE_KEYS;
        let cells: std::collections::BTreeMap<String, Value> = [
            ("deviceId", Value::Uuid(uuid::Uuid::new_v4())),
            ("publicKey", Value::Bytes(vec![1; 32])),
            ("mechanism", Value::String("jazz.wrap.x25519".to_owned())),
            ("version", Value::I64(1)),
            ("signingPublicKey", Value::Bytes(vec![2; 32])),
            (
                "signingMechanism",
                Value::String("jazz.sign.ed25519".to_owned()),
            ),
            ("signingVersion", Value::I64(1)),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
        core.server_state()
            .runtime()
            .unwrap()
            .with_db_for_test(move |db| {
                jazz::db::block_on(db.insert(DEVICE_KEYS, cells, Default::default()))
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            })
            .await
            .unwrap();
    }

    /// Delete every stored encryption setting, as a store written before
    /// the core decided one.
    async fn forget_settings(core: &JazzServer) {
        core.server_state()
            .runtime()
            .unwrap()
            .with_db_for_test(|db| {
                jazz::db::block_on(db.host_write("test_forget", async |conn| {
                    conn.execute_batch(
                        "DELETE FROM _jazz_host_device_account_settings \
                         WHERE name LIKE 'encryption.%'",
                    )
                    .await
                    .map_err(crate::portable::accounts::storage_error)
                }))
                .map_err(|error| error.to_string())
            })
            .await
            .unwrap();
    }

    /// Give the app its first E2EE row (a device key, as its first user's
    /// account bootstrap writes one) and run the tick after it, which locks
    /// a provisional stage in.
    async fn first_e2ee_row(core: &JazzServer) {
        insert_device_key(core).await;
        core.server_state().runtime().unwrap().tick_for_test().await;
    }

    /// The core's accepted position.
    async fn accepted_through(core: &JazzServer) -> u64 {
        core.server_state()
            .runtime()
            .unwrap()
            .with_db_for_test(|db| Ok(db.accepted_through()))
            .await
            .unwrap()
    }

    /// An encrypted app on a persistent store in `dir`.
    async fn start_encrypted(dir: &std::path::Path, app_id: jazz::tools::AppId) -> JazzServer {
        start_configured(dir, app_id, None).await
    }

    /// [`start_encrypted`], opened by a backend that configured `stage`
    /// for the core it opens (`encryption.classicalKeys` on `sqlite()`).
    async fn start_configured(
        dir: &std::path::Path,
        app_id: jazz::tools::AppId,
        stage: Option<crate::portable::encryption_settings::ClassicalKeys>,
    ) -> JazzServer {
        let (source, encryption) = encrypted_app();
        let mut builder = JazzServer::builder()
            .with_app_id(app_id)
            .with_data_dir(dir)
            .with_persistent_storage()
            .with_schema(source)
            .with_encryption(encryption);
        if let Some(stage) = stage {
            builder = builder.with_encryption_classical_keys(stage);
        }
        builder.start().await.expect("start an encrypted app")
    }

    /// A new encrypting app's stage is provisional until its first E2EE row
    /// (E2EE §2.13 "Default stage", as device accounts lock theirs at the
    /// first sign-in): nothing is stored, it tells `accept` with no cuts and
    /// serves clients that cannot read the stage. The first row (its first
    /// user's account) locks in `refuse`, with both cuts at the core's
    /// accepted position after that row, so the row keeps the `accept`
    /// rules it was written under; the core tells it and refuses older
    /// clients from then on. Later rows lock nothing again.
    #[tokio::test]
    async fn a_new_encrypting_app_locks_refuse_at_its_first_e2ee_row() {
        use crate::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};
        let dir = tempfile::tempdir().unwrap();
        let core = start_encrypted(dir.path(), jazz::tools::AppId::random()).await;
        assert_eq!(stored_settings(&core).await, EncryptionSettings::default());
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        // Ticks that accept no E2EE row lock nothing.
        core.server_state().runtime().unwrap().tick_for_test().await;
        assert_eq!(stored_settings(&core).await, EncryptionSettings::default());

        first_e2ee_row(&core).await;
        let row = accepted_through(&core).await;
        let stored = stored_settings(&core).await;
        assert_eq!(stored.classical_keys, ClassicalKeys::Refuse);
        let cut = stored.refuse_from.expect("a refusal cut");
        assert_eq!(stored.unpublished_from, Some(cut));
        assert!(cut >= row, "the first row is at or before the cut");
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Refuse {
                unpublished_from: cut,
                from: cut,
            })
        );
        assert!(!admits_older_clients(&core).await);
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, serde_json::json!({})).await,
            (
                StatusCode::OK,
                serde_json::json!({ "classicalKeys": "refuse" })
            )
        );

        first_e2ee_row(&core).await;
        assert_eq!(stored_settings(&core).await, stored, "locked once");
        core.shutdown().await;
    }

    /// The recovery the docs give for a new app whose first user is on an
    /// older client: lowering the locked `refuse` to `unpublished-only`
    /// through the admin route (what `setClassicalKeys(..., { allowLowering:
    /// true })` calls) and raising it back tells the core exactly the
    /// stages the E2EE recovery test in `jazz-e2ee-client`
    /// (`a_frozen_classical_first_user_after_lowering_to_unpublished_only`)
    /// builds with [`EncryptionSettings::switched`]: the earlier `refuse`
    /// span kept, then `unpublished-only`, then `refuse` again.
    ///
    /// [`EncryptionSettings::switched`]: crate::portable::encryption_settings::EncryptionSettings::switched
    #[tokio::test]
    async fn lowering_and_raising_through_the_admin_route_tells_the_switched_stages() {
        use crate::portable::encryption_settings::ClassicalKeys;
        let dir = tempfile::tempdir().unwrap();
        let core = start_encrypted(dir.path(), jazz::tools::AppId::random()).await;
        first_e2ee_row(&core).await;
        let locked = stored_settings(&core).await;
        assert_eq!(locked.classical_keys, ClassicalKeys::Refuse);
        let cut = locked.refuse_from.expect("a refusal cut");

        let told_stages = async |core: &JazzServer| {
            core.server_state()
                .runtime()
                .unwrap()
                .with_db_for_test(|db| Ok(db.encryption_stages()))
                .await
                .unwrap()
        };

        let lowered_at = accepted_through(&core).await;
        let unpublished = serde_json::json!({ "classicalKeys": "unpublished-only" });
        assert_eq!(
            command(
                &core,
                "encryption-settings",
                ADMIN,
                serde_json::json!({ "classicalKeys": "unpublished-only", "allowLowering": true }),
            )
            .await,
            (StatusCode::OK, unpublished)
        );
        let lowered = locked
            .clone()
            .switched(ClassicalKeys::UnpublishedOnly, lowered_at);
        assert_eq!(stored_settings(&core).await, lowered);
        assert_eq!(told_stages(&core).await, Some(lowered.stages()));
        assert_eq!(
            lowered.stages().earlier.last().map(|earlier| earlier.stage),
            Some(jazz::protocol::EncryptionStage::Refuse {
                unpublished_from: cut,
                from: cut,
            }),
            "the locked refuse span is kept"
        );

        insert_device_key(&core).await;
        core.server_state().runtime().unwrap().tick_for_test().await;
        let raised_at = accepted_through(&core).await;
        let refuse = serde_json::json!({ "classicalKeys": "refuse" });
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, refuse.clone()).await,
            (StatusCode::OK, refuse)
        );
        let raised = lowered.switched(ClassicalKeys::Refuse, raised_at);
        assert_eq!(stored_settings(&core).await, raised);
        assert_eq!(told_stages(&core).await, Some(raised.stages()));
        assert!(!admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// An app upgraded to encryption whose E2EE tables are still empty, by
    /// a restart onto an encrypting schema or by a deployment to a running
    /// core, stays provisional: nothing stored, `accept` told, and clients
    /// that cannot read the stage still served, until its first E2EE row.
    #[tokio::test]
    async fn an_upgraded_app_with_empty_e2ee_tables_refuses_no_older_client() {
        use crate::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};
        let (source, encryption) = encrypted_app();
        let core = JazzServer::start()
            .await
            .expect("start a core with no schema");
        crate::server::deployment::publish_source_bundle(
            core.server_state(),
            &source,
            Some(encryption),
        )
        .await
        .unwrap();
        core.server_state().runtime().unwrap().tick_for_test().await;
        assert_eq!(stored_settings(&core).await, EncryptionSettings::default());
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        first_e2ee_row(&core).await;
        assert_eq!(
            stored_settings(&core).await.classical_keys,
            ClassicalKeys::Refuse
        );
        assert!(!admits_older_clients(&core).await);
        core.shutdown().await;

        // Restarted onto the encrypting schema with its tables still empty.
        let dir = tempfile::tempdir().unwrap();
        let app_id = jazz::tools::AppId::random();
        let core = start_encrypted(dir.path(), app_id).await;
        core.shutdown().await;
        let core = start_encrypted(dir.path(), app_id).await;
        assert_eq!(stored_settings(&core).await, EncryptionSettings::default());
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// While the stage is provisional, a backend's `accept` is stored and
    /// wins: the first E2EE row then locks nothing in, and older clients
    /// stay served.
    #[tokio::test]
    async fn a_backends_accept_before_the_first_row_takes_effect() {
        use crate::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};
        let dir = tempfile::tempdir().unwrap();
        let core = start_encrypted(dir.path(), jazz::tools::AppId::random()).await;
        let accept = serde_json::json!({ "classicalKeys": "accept" });
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, accept.clone()).await,
            (StatusCode::OK, accept)
        );
        first_e2ee_row(&core).await;
        assert_eq!(
            stored_settings(&core).await,
            EncryptionSettings {
                classical_keys: ClassicalKeys::Accept,
                unpublished_from: None,
                refuse_from: None,
                earlier: Vec::new(),
            }
        );
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// The stage row `core` stores (`encryption.classical-keys`), read
    /// raw: `None` when none is stored, where [`stored_settings`] reads
    /// `accept`.
    async fn stored_stage_row(core: &JazzServer) -> Option<String> {
        core.server_state()
            .runtime()
            .unwrap()
            .with_db_for_test(|db| {
                jazz::db::block_on(db.host_write("test_read_row", async |conn| {
                    let row = async {
                        let mut statement = conn.prepare(
                            "SELECT value FROM _jazz_host_device_account_settings \
                             WHERE name = 'encryption.classical-keys'",
                            true,
                        )?;
                        match statement.query_row([], |row| row.get::<_, String>(0)).await {
                            Ok(value) => Ok(Some(value)),
                            Err(jazz::storage::SqlError::QueryReturnedNoRows) => Ok(None),
                            Err(error) => Err(error),
                        }
                    }
                    .await;
                    row.map_err(crate::portable::accounts::storage_error)
                }))
                .map_err(|error| error.to_string())
            })
            .await
            .unwrap()
    }

    /// An encrypting app whose store already holds E2EE rows and no stored
    /// stage (one from before the default, which never marked it
    /// provisional) starts at `accept`, stored, and keeps serving clients
    /// that cannot read the stage; its later rows lock nothing.
    #[tokio::test]
    async fn an_encrypting_app_holding_e2ee_rows_starts_at_accept() {
        use crate::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};
        let dir = tempfile::tempdir().unwrap();
        let app_id = jazz::tools::AppId::random();
        let core = start_encrypted(dir.path(), app_id).await;
        insert_device_key(&core).await;
        forget_settings(&core).await;
        core.shutdown().await;

        let core = start_encrypted(dir.path(), app_id).await;
        assert_eq!(stored_stage_row(&core).await.as_deref(), Some("accept"));
        assert_eq!(
            stored_settings(&core).await,
            EncryptionSettings {
                classical_keys: ClassicalKeys::Accept,
                unpublished_from: None,
                refuse_from: None,
                earlier: Vec::new(),
            }
        );
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);

        first_e2ee_row(&core).await;
        assert_eq!(stored_stage_row(&core).await.as_deref(), Some("accept"));
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// A lock the core did not store (it stopped, or the write failed,
    /// between the tick that accepted the first E2EE row and the lock) is
    /// made when it reopens: the app was marked provisional before any row
    /// could be accepted, so its rows are not taken for an upgraded app's,
    /// which would store `accept` for good.
    #[tokio::test]
    async fn a_lock_the_core_did_not_store_is_made_when_it_reopens() {
        use crate::portable::encryption_settings::ClassicalKeys;
        let dir = tempfile::tempdir().unwrap();
        let app_id = jazz::tools::AppId::random();
        let core = start_encrypted(dir.path(), app_id).await;
        core.server_state()
            .runtime()
            .unwrap()
            .fail_stage_locks_for_test()
            .await;
        first_e2ee_row(&core).await;
        first_e2ee_row(&core).await;
        assert_eq!(stored_stage_row(&core).await, None);
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;

        let core = start_encrypted(dir.path(), app_id).await;
        let stored = stored_settings(&core).await;
        assert_eq!(stored.classical_keys, ClassicalKeys::Refuse);
        let cut = stored.refuse_from.expect("a refusal cut");
        assert_eq!(stored.unpublished_from, Some(cut));
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Refuse {
                unpublished_from: cut,
                from: cut,
            })
        );
        assert!(!admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// [`a_lock_the_core_did_not_store_is_made_when_it_reopens`] for a core
    /// started with no schema, whose first deployment brings the E2EE
    /// tables, and reopened with none: it reloads the deployed versions.
    #[tokio::test]
    async fn a_lock_lost_after_the_first_deployment_is_made_on_reopen() {
        use crate::portable::encryption_settings::ClassicalKeys;
        let dir = tempfile::tempdir().unwrap();
        let app_id = jazz::tools::AppId::random();
        let start = async || {
            JazzServer::builder()
                .with_app_id(app_id)
                .with_data_dir(dir.path())
                .with_persistent_storage()
                .start()
                .await
                .expect("start a core with no schema")
        };
        let core = start().await;
        let (source, encryption) = encrypted_app();
        crate::server::deployment::publish_source_bundle(
            core.server_state(),
            &source,
            Some(encryption),
        )
        .await
        .unwrap();
        let runtime = core.server_state().runtime().unwrap();
        runtime.fail_stage_locks_for_test().await;
        first_e2ee_row(&core).await;
        assert_eq!(stored_stage_row(&core).await, None);
        core.shutdown().await;

        let core = start().await;
        assert_eq!(
            stored_settings(&core).await.classical_keys,
            ClassicalKeys::Refuse
        );
        assert!(!admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// Only live E2EE rows lock the stage: an app whose only E2EE row was
    /// deleted before a tick looked stays provisional.
    #[tokio::test]
    async fn a_deleted_e2ee_row_locks_nothing() {
        use crate::portable::encryption_settings::EncryptionSettings;
        use jazz::records::Value;
        use jazz::tools::deployment::artifact::system_tables::MEMBERS;
        let dir = tempfile::tempdir().unwrap();
        let core = start_encrypted(dir.path(), jazz::tools::AppId::random()).await;
        let runtime = core.server_state().runtime().unwrap();
        // A member row, the only system rows ever deleted.
        runtime
            .with_db_for_test(|db| {
                let cells = [
                    ("scopeId", Value::Uuid(uuid::Uuid::new_v4())),
                    ("identifier", Value::Uuid(uuid::Uuid::new_v4())),
                    ("accountId", Value::Uuid(uuid::Uuid::new_v4())),
                ]
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect();
                let written = jazz::db::block_on(db.insert(MEMBERS, cells, Default::default()))
                    .map_err(|error| error.to_string())?;
                jazz::db::block_on(db.delete(MEMBERS, written.row_uuid(), Default::default()))
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            })
            .await
            .unwrap();
        runtime.tick_for_test().await;
        assert_eq!(stored_settings(&core).await, EncryptionSettings::default());
        assert_eq!(stored_stage_row(&core).await, None);
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// A stage the backend set wins over the decision: set before the app
    /// encrypts, there is none. Set after the first E2EE row locked in
    /// `refuse`, a backend's setting only raises it, so `unpublished-only`
    /// changes nothing unless it allows lowering; then the switch rules
    /// apply (`unpublished-only` after `refuse` keeps its cut).
    #[tokio::test]
    async fn an_explicit_setting_wins_over_the_decided_stage() {
        use crate::portable::encryption_settings::ClassicalKeys;
        let (source, encryption) = encrypted_app();
        let core = JazzServer::start()
            .await
            .expect("start a core with no schema");
        let accept = serde_json::json!({ "classicalKeys": "accept" });
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, accept.clone()).await,
            (StatusCode::OK, accept.clone())
        );
        crate::server::deployment::publish_source_bundle(
            core.server_state(),
            &source,
            Some(encryption),
        )
        .await
        .unwrap();
        assert_eq!(
            stored_settings(&core).await.classical_keys,
            ClassicalKeys::Accept
        );
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;

        let dir = tempfile::tempdir().unwrap();
        let core = start_encrypted(dir.path(), jazz::tools::AppId::random()).await;
        first_e2ee_row(&core).await;
        let cut = stored_settings(&core).await.unpublished_from;
        let unpublished = serde_json::json!({ "classicalKeys": "unpublished-only" });
        assert_eq!(
            command(&core, "encryption-settings", ADMIN, unpublished.clone()).await,
            (
                StatusCode::OK,
                serde_json::json!({ "classicalKeys": "refuse" })
            )
        );
        assert_eq!(
            stored_settings(&core).await.classical_keys,
            ClassicalKeys::Refuse
        );
        assert_eq!(
            command(
                &core,
                "encryption-settings",
                ADMIN,
                serde_json::json!({ "classicalKeys": "unpublished-only", "allowLowering": true }),
            )
            .await,
            (StatusCode::OK, unpublished)
        );
        let stored = stored_settings(&core).await;
        assert_eq!(stored.classical_keys, ClassicalKeys::UnpublishedOnly);
        assert_eq!((stored.unpublished_from, stored.refuse_from), (cut, None));
        core.shutdown().await;
    }

    /// A backend that opens its core itself with `encryption.classicalKeys`
    /// starts a new store at that stage instead of the decided one, stored
    /// as a backend's setting (a stricter stage with its cuts); a store
    /// that holds a stage keeps it.
    #[tokio::test]
    async fn a_configured_stage_is_stored_in_place_of_the_decided_one() {
        use crate::portable::encryption_settings::{ClassicalKeys, EncryptionSettings};
        let dir = tempfile::tempdir().unwrap();
        let app_id = jazz::tools::AppId::random();
        let core = start_configured(dir.path(), app_id, Some(ClassicalKeys::Accept)).await;
        assert_eq!(
            stored_settings(&core).await,
            EncryptionSettings {
                classical_keys: ClassicalKeys::Accept,
                unpublished_from: None,
                refuse_from: None,
                earlier: Vec::new(),
            }
        );
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;

        // Reopened with another configured stage: the stored one stays.
        let core = start_configured(dir.path(), app_id, Some(ClassicalKeys::Refuse)).await;
        assert_eq!(
            stored_settings(&core).await.classical_keys,
            ClassicalKeys::Accept
        );
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;

        let dir = tempfile::tempdir().unwrap();
        let core = start_configured(
            dir.path(),
            jazz::tools::AppId::random(),
            Some(ClassicalKeys::UnpublishedOnly),
        )
        .await;
        let stored = stored_settings(&core).await;
        assert_eq!(stored.classical_keys, ClassicalKeys::UnpublishedOnly);
        assert!(stored.unpublished_from.is_some() && stored.refuse_from.is_none());
        assert!(!admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// The locked-in stage is stored: a restart after the app came to hold
    /// E2EE rows keeps `refuse` and its cuts instead of deciding again
    /// (which, with rows held, would store `accept`).
    #[tokio::test]
    async fn the_decided_stage_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let app_id = jazz::tools::AppId::random();
        let core = start_encrypted(dir.path(), app_id).await;
        first_e2ee_row(&core).await;
        let decided = stored_settings(&core).await;
        assert_eq!(
            decided.classical_keys,
            crate::portable::encryption_settings::ClassicalKeys::Refuse
        );
        insert_device_key(&core).await;
        core.shutdown().await;

        let core = start_encrypted(dir.path(), app_id).await;
        assert_eq!(stored_settings(&core).await, decided);
        assert_eq!(told_stage(&core).await, Some(decided.stage()));
        assert!(!admits_older_clients(&core).await);
        core.shutdown().await;
    }

    /// An app that does not encrypt gets no decision: nothing is stored, it
    /// tells `accept`, and it serves clients that cannot read the stage.
    #[tokio::test]
    async fn an_app_that_does_not_encrypt_gets_no_decided_stage() {
        use jazz::tools::public_schema::{ColumnType, SchemaBuilder, TableSchema};
        let schema = SchemaBuilder::new()
            .table(TableSchema::builder("notes").column("title", ColumnType::Text))
            .build();
        let core = JazzServer::start_with_schema(schema)
            .await
            .expect("start a plain app");
        assert_eq!(
            stored_settings(&core).await,
            crate::portable::encryption_settings::EncryptionSettings::default()
        );
        assert_eq!(
            told_stage(&core).await,
            Some(jazz::protocol::EncryptionStage::Accept)
        );
        assert!(admits_older_clients(&core).await);
        core.shutdown().await;
    }
}
