//! Logical account admission for the private RN adapter. Shared TypeScript
//! owns the enrolled handle; native code owns proof checking and OS paths.

use super::*;
use jazz::identity::DeviceAccountSecret;
use jazz::ids::AuthorSubject;

#[cfg(test)]
#[path = "tests/encrypted_foreground.rs"]
mod encrypted_foreground;

pub(super) struct AccountSessionOwner {
    pub runtime_token: u64,
    pub app_id: String,
    /// The app's real id, when it isn't its client's endpoint scope `app_id`
    /// (an RN client learns it from its backend, as a browser does): the
    /// account's encryption domain, and a device account's founding
    /// namespace. A device account's tokens stay signed for `app_id`.
    pub founding: Option<String>,
    pub environment: String,
    /// The device account's secret until the scope's first encrypted
    /// foreground takes it for its runtime's recovery at start (wiped when
    /// dropped). Nothing here keeps a copy after that.
    pub device_account_secret: Option<DeviceAccountSecret>,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct AccountSessionRequest {
    registry: String,
    app_id: String,
    env: String,
    account_id: jazz::account_registry::AccountId,
    issuer: String,
    subject: String,
    /// A device account's own token: it proves the account and is what
    /// its socket presents.
    #[serde(default)]
    jwt: Option<String>,
    /// The Ed25519 twin of a composite `jwt`, which proves the account here
    /// instead: a composite token is checked against its account's published
    /// key, and this runtime has no registry to find one in. The socket still
    /// presents `jwt`, which the core checks.
    #[serde(default)]
    author_token: Option<String>,
    /// Optional self-recovery secret, sent only with a matching device proof.
    #[serde(default, deserialize_with = "account_secret", skip_serializing)]
    device_account_secret: Option<DeviceAccountSecret>,
    /// For a user signed in through the app's backend: the app's own bearer,
    /// which that backend authenticates the socket by. Opaque here.
    #[serde(default)]
    bearer: Option<String>,
    server_url: Option<String>,
    #[serde(default)]
    claims: BTreeMap<String, serde_json::Value>,
    /// The app's real id, which its backend named, when it isn't `app_id`
    /// (its client's endpoint scope): the account's end-to-end encryption
    /// domain. For a device account it is also the namespace the account was
    /// founded under: the account is checked against it and its socket
    /// states it beside its token (`local_first_founding`). A user signed in
    /// through the backend states none: its backend vouches for its account.
    #[serde(default)]
    founding: Option<String>,
}

impl AccountSessionRequest {
    /// The app id named by `founding`, canonical: a UUID app id (any other is
    /// refused), and none for an account under `app_id` itself.
    fn checked_founding(&self) -> Result<Option<String>, JazzNativeRelayStatus> {
        let Some(founding) = &self.founding else {
            return Ok(None);
        };
        let founding = jazz::tools::AppId::from_string(founding.trim())
            .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?
            .uuid()
            .to_string();
        Ok(Some(founding))
    }
}

/// Verify the token that proves a device account to this runtime (its
/// `author_token`, else its `jwt`) for `app_id` (its audience), with its
/// account founded under `founding` where given (else `app_id`).
fn verify_founded_author(
    jwt: &str,
    app_id: &str,
    founding: Option<&str>,
    claimed_author: &str,
) -> Result<AuthorSubject, JazzNativeRelayStatus> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?
        .as_secs();
    jazz::tools::identity::verify_client_runtime_author_founded_until_at(
        jwt,
        app_id,
        founding,
        claimed_author,
        now,
    )
    .map(|(author, _)| author)
    .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)
}

// A later invalid request field must also drop the secret in zeroizing storage.
fn account_secret<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<DeviceAccountSecret>, D::Error> {
    use serde::Deserialize;
    Option::<String>::deserialize(input)?
        .map(DeviceAccountSecret::parse_owned)
        .transpose()
        .map_err(serde::de::Error::custom)
}

/// A new credential for the same principal: `jwt` for a local-first
/// account, `bearer` for a user signed in through the app's backend.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountSessionRefresh {
    #[serde(default)]
    jwt: Option<String>,
    /// As in [`AccountSessionRequest`].
    #[serde(default)]
    author_token: Option<String>,
    #[serde(default)]
    bearer: Option<String>,
    claims: BTreeMap<String, serde_json::Value>,
}

fn advisory_claims(
    author: AuthorSubject,
    claims: BTreeMap<String, serde_json::Value>,
) -> Result<BTreeMap<String, Value>, JazzNativeRelayStatus> {
    use jazz::tools::policy_claims::{
        NumericClaimOrigin, canonical_policy_binding_claims, json_value_to_policy_claim,
    };
    let mut projected = BTreeMap::new();
    for (name, value) in claims {
        if let Some(value) = json_value_to_policy_claim(value, NumericClaimOrigin::JavaScript)
            .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?
        {
            projected.insert(name, value);
        }
    }
    Ok(canonical_policy_binding_claims(&author, projected))
}

impl AccountSessionRequest {
    fn prepare(
        mut self,
        storage_root: &std::path::Path,
    ) -> Result<PendingPrivateSession, JazzNativeRelayStatus> {
        let founding = self.checked_founding()?;
        let local_first = self.issuer == jazz::tools::identity::DEVICE_ACCOUNT_ISSUER;
        // Founded under it: a device account. A backend user only encrypts
        // under it; its backend decides its account.
        let founded = founding.clone().filter(|_| local_first);
        let app = jazz::tools::AppId::from_string(&self.app_id)
            .unwrap_or_else(|_| jazz::tools::AppId::from_name(&self.app_id));
        let canonical_app = app.uuid().to_string();
        let registry = validate_private_session_endpoint(&self.registry)?;
        let suffix = format!("/apps/{}/accounts", app.uuid());
        if registry.as_str() != self.registry
            || registry.query().is_some()
            || registry.fragment().is_some()
            || !registry.username().is_empty()
            || registry.password().is_some()
            || !registry.path().ends_with(&suffix)
            || !storage_root.is_absolute()
        {
            return Err(JazzNativeRelayStatus::LifecycleFailure);
        }
        if let Some(server) = &self.server_url {
            let mut transport =
                url::Url::parse(server).map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?;
            match transport.scheme() {
                "ws" => {
                    transport
                        .set_scheme("http")
                        .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?;
                }
                "wss" => {
                    transport
                        .set_scheme("https")
                        .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?;
                }
                _ => {}
            }
            let mut expected = validate_private_session_endpoint(transport.as_str())?;
            if expected.query().is_some()
                || expected.fragment().is_some()
                || !expected.username().is_empty()
                || expected.password().is_some()
            {
                return Err(JazzNativeRelayStatus::LifecycleFailure);
            }
            expected.set_path(&format!(
                "{}{}",
                expected.path().trim_end_matches('/'),
                suffix
            ));
            if expected != registry {
                return Err(JazzNativeRelayStatus::LifecycleFailure);
            }
            self.server_url = Some(transport.to_string());
        }
        // Exactly one credential, of the account's kind: a core admits no
        // other token, and an app's backend reads only its own bearer.
        let credential = (local_first, self.jwt, self.author_token, self.bearer);
        let (author, bearer, backend_session) = match credential {
            (true, Some(jwt), author_token, None) => {
                let projected = jazz::tools::unverified_jwt_scope_subject(&jwt)
                    .ok_or(JazzNativeRelayStatus::LifecycleFailure)?;
                if projected != (self.issuer.clone(), self.subject.clone()) {
                    return Err(JazzNativeRelayStatus::LifecycleFailure);
                }
                let claimed = serde_json::to_string(&[
                    self.account_id.0.to_string(),
                    self.issuer.clone(),
                    self.subject.clone(),
                ])
                .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?;
                let author = verify_founded_author(
                    author_token.as_deref().unwrap_or(&jwt),
                    &self.app_id,
                    founded.as_deref(),
                    &claimed,
                )?;
                (author, jwt, None)
            }
            (false, None, None, Some(bearer)) if !bearer.is_empty() => {
                // Signed in through the app's backend: it decides who the
                // bearer is and vouches for the session the socket states.
                // This projection cannot admit a forged remote write.
                let author = AuthorSubject::authenticated(&self.issuer, &self.subject)
                    .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?
                    .with_account(self.account_id);
                let stated = serde_json::json!({
                    "account_id": self.account_id.0.to_string(),
                    "issuer": self.issuer.clone(),
                    "user_id": self.subject.clone(),
                    "claims": self.claims.clone(),
                    "authMode": "external",
                });
                (author, bearer, Some(stated))
            }
            _ => return Err(JazzNativeRelayStatus::LifecycleFailure),
        };
        // Versioned local filename derivation: domain, BE-u32 byte lengths
        // plus UTF-8 registry/app/environment, then the 16 account UUID bytes.
        let mut root = b"jazz-native-account-root-v1\0".to_vec();
        for part in [&self.registry, &canonical_app, &self.env] {
            let length =
                u32::try_from(part.len()).map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?;
            root.extend_from_slice(&length.to_be_bytes());
            root.extend_from_slice(part.as_bytes());
        }
        root.extend_from_slice(self.account_id.0.as_bytes());
        let scope = RelayScopeRequest {
            app_namespace: self.registry,
            storage_namespace: serde_json::to_string(&(&canonical_app, &self.env))
                .map_err(|_| JazzNativeRelayStatus::LifecycleFailure)?,
            auth_scope: Some(author.canonical().to_owned()),
        };
        RelayScope::from(scope.clone())
            .validate()
            .map_err(relay_status)?;
        Ok(PendingPrivateSession {
            scope,
            sqlite_path: storage_root
                .join(format!("{}.sqlite", jazz::sha256::hash(&root).to_hex()))
                .display()
                .to_string(),
            identity: fresh_client_identity(author).map_err(relay_status)?,
            claims: advisory_claims(author, self.claims)?,
            socket: self.server_url.map(|server_url| PrivateRelaySocketSession {
                server_url,
                app_id: self.app_id,
                bearer,
                backend_session,
                founding: founded,
            }),
        })
    }
}

/// Start an account session using logical handle metadata and a platform-owned
/// absolute storage root. Claims are the shared JS advisory projection, never
/// remote authority. No caller-selected filename is accepted. Attach the
/// canonical schema separately.
///
/// # Safety
/// `lease` must be live; request/root pointers must reference their stated byte
/// lengths; `out` must be writable and empty or previously freed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jazz_native_relay_host_lease_begin_account_session_json(
    lease: *mut JazzNativeRelayHostLease,
    request: *const u8,
    request_len: usize,
    storage_root: *const u8,
    storage_root_len: usize,
    out: *mut JazzNativeRelayBytes,
) -> JazzNativeRelayStatus {
    ffi_call(|| {
        unsafe { reset_out(out, JazzNativeRelayBytes::EMPTY)? };
        let lease = unsafe { live_arg(lease)? };
        let request =
            unsafe { bounded_bytes_arg(request, request_len, NATIVE_RELAY_ADMISSION_MAX_BYTES)? };
        let root = unsafe { bounded_bytes_arg(storage_root, storage_root_len, 16 * 1024)? };
        let root = match std::str::from_utf8(root) {
            Ok(root) if !root.contains('\0') => std::path::Path::new(root),
            _ => return Err(JazzNativeRelayStatus::InvalidArgument),
        };
        let mut request = serde_json::from_slice::<AccountSessionRequest>(request)
            .map_err(|_| JazzNativeRelayStatus::InvalidCommand)?;
        let device_account_secret = request.device_account_secret.take();
        // A recovery secret is accepted only if it is the account's own
        // signing root. The normal admission below still verifies its JWT.
        if let Some(secret) = &device_account_secret
            && (request.issuer != jazz::identity::DEVICE_ACCOUNT_ISSUER
                || jazz::identity::derive_user_id(secret.as_bytes()).to_string() != request.subject)
        {
            return Err(JazzNativeRelayStatus::LifecycleFailure);
        }
        let owner = AccountSessionOwner {
            runtime_token: lease.runtime_token,
            app_id: request.app_id.clone(),
            founding: request.checked_founding()?,
            environment: request.env.clone(),
            device_account_secret,
        };
        let pending = request.prepare(root)?;
        let mut host = lease.lock()?;
        if host
            .invalidated_runtime_tokens
            .contains(&lease.runtime_token)
        {
            return Err(JazzNativeRelayStatus::InvalidHandle);
        }
        let capability = host.allocate_admission_capability().map_err(relay_status)?;
        host.pending_private_sessions.insert(capability, pending);
        host.account_session_owners.insert(capability, owner);
        unsafe { write_capability_out(out, capability) };
        Ok(())
    })
}

/// Attach a schema to a setup owned by this runtime lease.
///
/// # Safety
/// All pointers must be live for their stated lengths; `out` must be writable
/// and empty or previously freed. The capability has exactly 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jazz_native_relay_host_lease_attach_account_schema_json(
    lease: *mut JazzNativeRelayHostLease,
    capability: *const u8,
    capability_len: usize,
    schema: *const u8,
    schema_len: usize,
    out: *mut JazzNativeRelayBytes,
) -> JazzNativeRelayStatus {
    ffi_call(|| {
        unsafe { reset_out(out, JazzNativeRelayBytes::EMPTY)? };
        let lease = unsafe { live_arg(lease)? };
        let capability = unsafe { capability_arg(capability, capability_len)? };
        let schema =
            unsafe { bounded_bytes_arg(schema, schema_len, NATIVE_RELAY_ADMISSION_MAX_BYTES)? };
        let schema =
            std::str::from_utf8(schema).map_err(|_| JazzNativeRelayStatus::InvalidCommand)?;
        let mut host = lease.lock()?;
        if host
            .account_session_owners
            .get(&capability)
            .map(|owner| owner.runtime_token)
            != Some(lease.runtime_token)
        {
            return Err(JazzNativeRelayStatus::InvalidHandle);
        }
        let admitted = host.attach_canonical_schema(capability, schema)?;
        unsafe { write_capability_out(out, admitted) };
        Ok(())
    })
}

/// Release pending or admitted account setup owned by this runtime. Close the
/// foreground normally first when a clean shutdown is required.
///
/// # Safety
/// `lease` must be live and `capability` must reference 32 readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jazz_native_relay_host_lease_release_account_session(
    lease: *mut JazzNativeRelayHostLease,
    capability: *const u8,
    capability_len: usize,
) -> JazzNativeRelayStatus {
    ffi_call(|| {
        let lease = unsafe { live_arg(lease)? };
        let capability = unsafe { capability_arg(capability, capability_len)? };
        let mut host = lease.lock()?;
        match host.account_session_owners.get(&capability) {
            Some(owner) if owner.runtime_token != lease.runtime_token => {
                return Err(JazzNativeRelayStatus::InvalidHandle);
            }
            None => return Ok(()),
            _ => {}
        }
        host.revoke_scope(capability)?;
        Ok(())
    })
}

/// Refresh the bearer for the exact identity already admitted by this handle.
/// No account, principal, registry, or transport change is accepted here.
///
/// # Safety
/// `lease` must be live; capability and token pointers must be readable for
/// their stated lengths. The capability has exactly 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jazz_native_relay_host_lease_refresh_account_session(
    lease: *mut JazzNativeRelayHostLease,
    capability: *const u8,
    capability_len: usize,
    token: *const u8,
    token_len: usize,
) -> JazzNativeRelayStatus {
    ffi_call(|| {
        let lease = unsafe { live_arg(lease)? };
        let capability = unsafe { capability_arg(capability, capability_len)? };
        let token =
            unsafe { bounded_bytes_arg(token, token_len, NATIVE_RELAY_ADMISSION_MAX_BYTES)? };
        let refresh: AccountSessionRefresh = std::str::from_utf8(token)
            .ok()
            .and_then(|token| serde_json::from_str(token).ok())
            .ok_or(JazzNativeRelayStatus::InvalidCommand)?;
        let mut host = lease.lock()?;
        let owner = match host.account_session_owners.get(&capability) {
            Some(owner) if owner.runtime_token == lease.runtime_token => owner,
            _ => return Err(JazzNativeRelayStatus::InvalidHandle),
        };
        let author = if let Some(pending) = host.pending_private_sessions.get(&capability) {
            pending.identity.author
        } else if let Some(admitted) = host.admitted_scopes.get(&capability) {
            admitted.config.identity.author
        } else {
            return Err(JazzNativeRelayStatus::InvalidHandle);
        };
        let local_first =
            author.principal_parts().0 == jazz::tools::identity::DEVICE_ACCOUNT_ISSUER;
        let credential = (
            local_first,
            &refresh.jwt,
            &refresh.author_token,
            &refresh.bearer,
        );
        let token = match credential {
            (true, Some(jwt), author_token, None) => {
                if jazz::tools::unverified_jwt_scope_subject(jwt) != Some(author.principal_parts())
                    || verify_founded_author(
                        author_token.as_deref().unwrap_or(jwt),
                        &owner.app_id,
                        owner.founding.as_deref(),
                        author.canonical(),
                    )
                    .is_err()
                {
                    return Err(JazzNativeRelayStatus::LifecycleFailure);
                }
                jwt.as_str()
            }
            // The app's backend decides who a new bearer is: a different
            // user is refused there, against the session the socket states.
            (false, None, None, Some(bearer)) if !bearer.is_empty() => bearer.as_str(),
            _ => return Err(JazzNativeRelayStatus::LifecycleFailure),
        };
        let claims = advisory_claims(author, refresh.claims)?;
        if let Some(pending) = host.pending_private_sessions.get_mut(&capability) {
            pending.claims = claims;
            if let Some(socket) = &mut pending.socket {
                socket.bearer = token.to_owned();
            }
            return Ok(());
        }
        host.promote_account_scope_snapshot(capability, token, claims)
    })
}

impl NativeRelayHost {
    pub(super) fn promote_account_scope_snapshot(
        &mut self,
        capability: AdmissionCapability,
        token: &str,
        claims: BTreeMap<String, Value>,
    ) -> Result<(), JazzNativeRelayStatus> {
        let config = self.admitted_scopes[&capability].config.clone();
        let scope = config.scope.clone();
        let author = config.identity.author;
        let changed = self.admitted_scopes.iter().any(|(id, entry)| {
            entry.config.scope == scope
                && self.account_session_owners.contains_key(id)
                && (entry.claims != claims
                    || self
                        .private_socket_sessions
                        .get(id)
                        .is_some_and(|socket| socket.bearer != token))
        });
        if !changed {
            return Ok(());
        }
        let mut live_relay = self
            .relays
            .values()
            .find(|relay| relay.scope == scope)
            .map(|relay| relay.relay.clone());
        if live_relay.is_none() && self.private_scope_workers.contains_key(&scope) {
            live_relay = Some(self.open_admitted_relay(capability, config)?);
        }
        let replacement = if !self.explicitly_offline_scopes.contains(&scope) {
            match (
                live_relay.as_ref(),
                self.private_socket_sessions.get(&capability),
            ) {
                (Some(relay), Some(session)) => {
                    let mut session = session.clone();
                    session.bearer = token.to_owned();
                    Some(Self::prepare_private_scope_worker(
                        capability,
                        relay.clone(),
                        author,
                        session,
                        self.socket_connector(),
                        self.socket_network_path(),
                        self.socket_link_policy(),
                    )?)
                }
                _ => None,
            }
        } else {
            None
        };
        if let Some(relay) = &live_relay {
            let next = claims.clone();
            if let Err(error) = relay.refresh_account_claims(author, next) {
                return Err(relay_status(error));
            }
        }
        let siblings = self
            .admitted_scopes
            .iter()
            .filter_map(|(id, entry)| {
                (entry.config.scope == scope && self.account_session_owners.contains_key(id))
                    .then_some(*id)
            })
            .collect::<Vec<_>>();
        for sibling in siblings {
            self.admitted_scopes
                .get_mut(&sibling)
                .expect("admitted sibling")
                .claims = claims.clone();
            if let Some(socket) = self.private_socket_sessions.get_mut(&sibling) {
                socket.bearer = token.to_owned();
            }
        }
        // Foregrounds remain attached to the same durable relay. Replacing only
        // its upstream socket is the same lifecycle used by disconnect/reconnect.
        self.private_scope_workers.remove(&scope);
        if let Some(replacement) = replacement {
            replacement._worker.activate();
            self.private_scope_workers
                .insert(scope.clone(), replacement);
            self.refresh_link_wakes(&scope);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn external(subject: &str) -> AccountSessionRequest {
        let app_id = "07070707-0707-0707-0707-070707070707".to_owned();
        AccountSessionRequest {
            registry: format!("https://edge.example/apps/{app_id}/accounts"),
            app_id,
            env: "test".into(),
            account_id: jazz::account_registry::AccountId(
                "08080808-0808-0808-0808-080808080808".parse().unwrap(),
            ),
            issuer: "https://issuer.example".into(),
            subject: subject.into(),
            jwt: None,
            author_token: None,
            device_account_secret: None,
            // The app's own bearer for its backend: opaque to the relay.
            bearer: Some(format!("x.app-session-{subject}")),
            server_url: None,
            claims: BTreeMap::new(),
            founding: None,
        }
    }

    /// [`external`] with a sync server, so its setup has a socket.
    fn external_with_server(subject: &str) -> AccountSessionRequest {
        AccountSessionRequest {
            server_url: Some("https://edge.example".into()),
            ..external(subject)
        }
    }

    /// Alice can admit her own device secret with or without encryption support.
    /// A well-formed secret for Bob fails the identity check, and malformed text fails decoding.
    #[test]
    fn admission_checks_the_device_account_secret_against_its_subject() {
        use jazz::identity::{DEVICE_ACCOUNT_ISSUER, derive_user_id, mint_jazz_self_signed_token};
        let root = tempfile::tempdir().unwrap();
        let root = root.path().as_os_str().as_encoded_bytes();
        let mut alice = external("alice");
        let seed = [7; 32];
        alice.subject = derive_user_id(&seed).to_string();
        alice.account_id = jazz::account_registry::device_account_id(
            alice.app_id.parse().unwrap(),
            &alice.subject,
        );
        alice.issuer = DEVICE_ACCOUNT_ISSUER.into();
        alice.jwt = Some(
            mint_jazz_self_signed_token(&seed, DEVICE_ACCOUNT_ISSUER, &alice.app_id, 3600).unwrap(),
        );
        alice.bearer = None;
        let mut request = serde_json::to_value(alice).unwrap();
        unsafe {
            let host = jazz_native_relay_host_new();
            let lease = jazz_native_relay_host_retain(host, 1);
            let mut admit = |text: &str| {
                request["device_account_secret"] = serde_json::json!(text);
                let bytes = serde_json::to_vec(&request).unwrap();
                let mut out = JazzNativeRelayBytes::EMPTY;
                let status = jazz_native_relay_host_lease_begin_account_session_json(
                    lease,
                    bytes.as_ptr(),
                    bytes.len(),
                    root.as_ptr(),
                    root.len(),
                    &mut out,
                );
                jazz_native_relay_bytes_free(&mut out);
                status
            };
            assert_eq!(
                admit("jazz-auth-v1:BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc"),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                admit("jazz-auth-v1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
                JazzNativeRelayStatus::LifecycleFailure
            );
            assert_eq!(
                admit("jazz-auth-v1:BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwd"),
                JazzNativeRelayStatus::InvalidCommand
            );
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    // This C-ABI admission test inspects host state because a status/output
    // assertion alone cannot prove the rejected bearer was not retained.
    #[test]
    fn remote_plaintext_transport_fails_before_account_admission() {
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let mut request = external("alice");
        request.server_url = Some("http://edge.example".into());
        let request = serde_json::to_vec(&request).unwrap();

        unsafe {
            let host = jazz_native_relay_host_new();
            let lease = jazz_native_relay_host_retain(host, 1);
            let mut out = JazzNativeRelayBytes::EMPTY;
            let status = jazz_native_relay_host_lease_begin_account_session_json(
                lease,
                request.as_ptr(),
                request.len(),
                root_bytes.as_ptr(),
                root_bytes.len(),
                &mut out,
            );

            assert_eq!(status, JazzNativeRelayStatus::RemotePlaintextEndpoint);
            assert!(out.data.is_null());
            assert_eq!(out.len, 0);
            let state = match (*lease).inner.lock() {
                Ok(state) => state,
                Err(_) => panic!("relay host mutex poisoned"),
            };
            assert!(state.pending_private_sessions.is_empty());
            assert!(state.account_session_owners.is_empty());
            assert!(state.admitted_scopes.is_empty());
            assert!(state.private_socket_sessions.is_empty());
            drop(state);
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    #[test]
    fn account_setup_separates_durable_account_from_live_identity_and_transport() {
        // Pre-schema private admission has no public Db to inspect; verify
        // the resulting authority/root before any database is opened.
        let root = tempfile::tempdir().unwrap();
        let alice = external("alice").prepare(root.path()).unwrap();
        let bob = external("bob").prepare(root.path()).unwrap();
        assert_eq!(
            std::path::Path::new(&alice.sqlite_path)
                .file_name()
                .unwrap()
                .to_str()
                .unwrap(),
            "e72c6bbe2a297083794db28b9a713187d28274e4af741f21b705b7944f584eb6.sqlite"
        );
        assert_eq!(alice.sqlite_path, bob.sqlite_path);
        assert_ne!(alice.scope.auth_scope, bob.scope.auth_scope);
        assert!(alice.socket.is_none());
        let mut online = external("alice");
        online.server_url = Some("wss://edge.example".into());
        let online = online.prepare(root.path()).unwrap();
        assert_eq!(alice.sqlite_path, online.sqlite_path);
        assert!(online.socket.is_some());
        let mut other_registry = external("alice");
        other_registry.registry = other_registry
            .registry
            .replace("edge.example", "other.example");
        assert_ne!(
            alice.sqlite_path,
            other_registry.prepare(root.path()).unwrap().sqlite_path
        );
        let mut other_env = external("alice");
        other_env.env = "production".into();
        assert_ne!(
            alice.sqlite_path,
            other_env.prepare(root.path()).unwrap().sqlite_path
        );
        let mut wrong_transport = external("alice");
        wrong_transport.server_url = Some("https://other.example".into());
        assert!(wrong_transport.prepare(root.path()).is_err());
        // A user signed in through the app's backend brings the app's bearer
        // only: no token of a kind no core or backend admits, and not none.
        let mut with_token = external("alice");
        with_token.jwt = Some("x.alice.x".into());
        assert!(with_token.prepare(root.path()).is_err());
        let mut without_bearer = external("alice");
        without_bearer.bearer = Some(String::new());
        assert!(without_bearer.prepare(root.path()).is_err());
        assert!(
            external("alice")
                .prepare(std::path::Path::new("relative"))
                .is_err()
        );
        let mut named = external("alice");
        named.app_id = "named-account-app".into();
        let canonical = jazz::tools::AppId::from_name(&named.app_id)
            .uuid()
            .to_string();
        named.registry = format!("https://edge.example/apps/{canonical}/accounts");
        let mut uuid = external("alice");
        uuid.app_id = canonical;
        uuid.registry = named.registry.clone();
        let named = named.prepare(root.path()).unwrap();
        let uuid = uuid.prepare(root.path()).unwrap();
        assert_eq!(named.sqlite_path, uuid.sqlite_path);
        assert_eq!(named.scope.storage_namespace, uuid.scope.storage_namespace);
    }

    #[test]
    fn account_context_shutdown_preserves_sibling_foreground() {
        // Native capability ownership is below the public query API: prove
        // separate foreground lifetimes across two logical context admissions.
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let request = serde_json::to_vec(&external("alice")).unwrap();
        let schema = JazzSchema::new(&jazz::tools::SchemaBuilder::new().build()).unwrap();
        let schema = serde_json::to_vec(schema.public_schema()).unwrap();
        unsafe {
            let host = jazz_native_relay_host_new();
            let lease = jazz_native_relay_host_retain(host, 1);
            let attach = || {
                let mut out = JazzNativeRelayBytes::EMPTY;
                assert_eq!(
                    jazz_native_relay_host_lease_begin_account_session_json(
                        lease,
                        request.as_ptr(),
                        request.len(),
                        root_bytes.as_ptr(),
                        root_bytes.len(),
                        &mut out
                    ),
                    JazzNativeRelayStatus::Ok
                );
                let pending = std::slice::from_raw_parts(out.data, out.len).to_vec();
                jazz_native_relay_bytes_free(&mut out);
                assert_eq!(
                    jazz_native_relay_host_lease_attach_account_schema_json(
                        lease,
                        pending.as_ptr(),
                        pending.len(),
                        schema.as_ptr(),
                        schema.len(),
                        &mut out
                    ),
                    JazzNativeRelayStatus::Ok
                );
                let capability = std::slice::from_raw_parts(out.data, out.len).to_vec();
                jazz_native_relay_bytes_free(&mut out);
                let mut foreground = 0;
                assert_eq!(
                    jazz_native_relay_host_lease_open_attached_foreground(
                        lease,
                        capability.as_ptr(),
                        capability.len(),
                        &mut foreground
                    ),
                    JazzNativeRelayStatus::Ok
                );
                (capability, foreground)
            };
            let (first, first_foreground) = attach();
            let (second, second_foreground) = attach();
            assert_ne!(first_foreground, second_foreground);
            let mut closed = false;
            assert_eq!(
                jazz_native_relay_host_lease_close_attached_foreground(
                    lease,
                    first_foreground,
                    &mut closed
                ),
                JazzNativeRelayStatus::Ok
            );
            assert!(closed);
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    first.as_ptr(),
                    first.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_tick_attached_foreground(lease, second_foreground),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_close_attached_foreground(
                    lease,
                    second_foreground,
                    &mut closed
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    second.as_ptr(),
                    second.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            let (reopened, foreground) = attach();
            assert_eq!(
                jazz_native_relay_host_lease_tick_attached_foreground(lease, foreground),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    reopened.as_ptr(),
                    reopened.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    #[test]
    fn refresh_of_unopened_sibling_keeps_active_scope_worker() {
        // A retained socket worker has no public row result while its endpoint
        // is offline; inspect ownership to catch a silent transport loss.
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let mut request = external("alice");
        request.registry = request
            .registry
            .replace("https://edge.example", "http://127.0.0.1:9");
        request.server_url = Some("http://127.0.0.1:9".into());
        let refresh_bearer = request.bearer.clone();
        let request = serde_json::to_vec(&request).unwrap();
        let schema = JazzSchema::new(&jazz::tools::SchemaBuilder::new().build()).unwrap();
        let schema = serde_json::to_vec(schema.public_schema()).unwrap();
        unsafe {
            let host = jazz_native_relay_host_new();
            let lease = jazz_native_relay_host_retain(host, 1);
            let attach = |open| {
                let mut out = JazzNativeRelayBytes::EMPTY;
                assert_eq!(
                    jazz_native_relay_host_lease_begin_account_session_json(
                        lease,
                        request.as_ptr(),
                        request.len(),
                        root_bytes.as_ptr(),
                        root_bytes.len(),
                        &mut out
                    ),
                    JazzNativeRelayStatus::Ok
                );
                let pending = std::slice::from_raw_parts(out.data, out.len).to_vec();
                jazz_native_relay_bytes_free(&mut out);
                assert_eq!(
                    jazz_native_relay_host_lease_attach_account_schema_json(
                        lease,
                        pending.as_ptr(),
                        pending.len(),
                        schema.as_ptr(),
                        schema.len(),
                        &mut out
                    ),
                    JazzNativeRelayStatus::Ok
                );
                let capability = std::slice::from_raw_parts(out.data, out.len).to_vec();
                jazz_native_relay_bytes_free(&mut out);
                if open {
                    let mut foreground = 0;
                    assert_eq!(
                        jazz_native_relay_host_lease_open_attached_foreground(
                            lease,
                            capability.as_ptr(),
                            capability.len(),
                            &mut foreground
                        ),
                        JazzNativeRelayStatus::Ok
                    );
                }
                capability
            };
            let first = attach(true);
            let second = attach(false);
            assert_eq!((*host).inner.lock().unwrap().private_scope_workers.len(), 1);
            let refresh = serde_json::to_vec(&serde_json::json!({
                "bearer": refresh_bearer,
                "claims": {"role": "editor"}
            }))
            .unwrap();
            assert_eq!(
                jazz_native_relay_host_lease_refresh_account_session(
                    lease,
                    second.as_ptr(),
                    second.len(),
                    refresh.as_ptr(),
                    refresh.len(),
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                (*host).inner.lock().unwrap().private_scope_workers.len(),
                1,
                "refreshing an unopened sibling must not drop the active scope worker"
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    second.as_ptr(),
                    second.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    first.as_ptr(),
                    first.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    #[test]
    fn rotated_sibling_promotes_only_after_valid_schema() {
        // Credential snapshots and worker ownership are private native state;
        // the ABI canary verifies failed attachment cannot mutate live siblings.
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let online = |request: &mut AccountSessionRequest| {
            request.registry = request
                .registry
                .replace("https://edge.example", "http://127.0.0.1:9");
            request.server_url = Some("http://127.0.0.1:9".into());
        };
        let mut first_request = external("alice");
        online(&mut first_request);
        let mut second_request = external("alice");
        online(&mut second_request);
        second_request.bearer = second_request.bearer.map(|b| b.replacen("x.", "y.", 1));
        let rotated_bearer = second_request.bearer.clone().unwrap();
        second_request
            .claims
            .insert("role".into(), serde_json::Value::String("editor".into()));
        let mut malformed_request = external("alice");
        online(&mut malformed_request);
        malformed_request.bearer = malformed_request.bearer.map(|b| b.replacen("x.", "z.", 1));
        malformed_request
            .claims
            .insert("role".into(), serde_json::Value::String("admin".into()));
        let first_request = serde_json::to_vec(&first_request).unwrap();
        let second_request = serde_json::to_vec(&second_request).unwrap();
        let malformed_request = serde_json::to_vec(&malformed_request).unwrap();
        let schema = JazzSchema::new(&jazz::tools::SchemaBuilder::new().build()).unwrap();
        let schema = serde_json::to_vec(schema.public_schema()).unwrap();
        unsafe {
            let host = jazz_native_relay_host_new();
            let lease = jazz_native_relay_host_retain(host, 1);
            let begin = |request: &[u8]| {
                let mut out = JazzNativeRelayBytes::EMPTY;
                assert_eq!(
                    jazz_native_relay_host_lease_begin_account_session_json(
                        lease,
                        request.as_ptr(),
                        request.len(),
                        root_bytes.as_ptr(),
                        root_bytes.len(),
                        &mut out
                    ),
                    JazzNativeRelayStatus::Ok
                );
                let pending = std::slice::from_raw_parts(out.data, out.len).to_vec();
                jazz_native_relay_bytes_free(&mut out);
                pending
            };
            let attach = |pending: &[u8]| {
                let mut out = JazzNativeRelayBytes::EMPTY;
                assert_eq!(
                    jazz_native_relay_host_lease_attach_account_schema_json(
                        lease,
                        pending.as_ptr(),
                        pending.len(),
                        schema.as_ptr(),
                        schema.len(),
                        &mut out
                    ),
                    JazzNativeRelayStatus::Ok
                );
                let admitted = std::slice::from_raw_parts(out.data, out.len).to_vec();
                jazz_native_relay_bytes_free(&mut out);
                admitted
            };
            let first = attach(&begin(&first_request));
            let mut first_foreground = 0;
            assert_eq!(
                jazz_native_relay_host_lease_open_attached_foreground(
                    lease,
                    first.as_ptr(),
                    first.len(),
                    &mut first_foreground
                ),
                JazzNativeRelayStatus::Ok
            );
            let second = attach(&begin(&second_request));
            let mut second_foreground = 0;
            assert_eq!(
                jazz_native_relay_host_lease_open_attached_foreground(
                    lease,
                    second.as_ptr(),
                    second.len(),
                    &mut second_foreground
                ),
                JazzNativeRelayStatus::Ok
            );
            {
                let inner = (*host).inner.lock().unwrap();
                assert_eq!(inner.private_scope_workers.len(), 1);
                assert!(
                    inner
                        .admitted_scopes
                        .values()
                        .all(|entry| entry.claims.get("\0claims:role")
                            == Some(&Value::String("editor".into())))
                );
                assert!(
                    inner
                        .private_socket_sessions
                        .values()
                        .all(|socket| socket.bearer == rotated_bearer)
                );
            }
            let malformed = begin(&malformed_request);
            let mut out = JazzNativeRelayBytes::EMPTY;
            assert_eq!(
                jazz_native_relay_host_lease_attach_account_schema_json(
                    lease,
                    malformed.as_ptr(),
                    malformed.len(),
                    b"not json".as_ptr(),
                    b"not json".len(),
                    &mut out
                ),
                JazzNativeRelayStatus::LifecycleFailure
            );
            {
                let inner = (*host).inner.lock().unwrap();
                assert_eq!(inner.admitted_scopes.len(), 2);
                assert_eq!(inner.private_scope_workers.len(), 1);
                assert!(
                    inner
                        .admitted_scopes
                        .values()
                        .all(|entry| entry.claims.get("\0claims:role")
                            == Some(&Value::String("editor".into())))
                );
                assert!(
                    inner
                        .private_socket_sessions
                        .values()
                        .all(|socket| socket.bearer == rotated_bearer)
                );
            }
            let mut closed = false;
            assert_eq!(
                jazz_native_relay_host_lease_close_attached_foreground(
                    lease,
                    first_foreground,
                    &mut closed
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_close_attached_foreground(
                    lease,
                    second_foreground,
                    &mut closed
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    first.as_ptr(),
                    first.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    lease,
                    second.as_ptr(),
                    second.len()
                ),
                JazzNativeRelayStatus::Ok
            );
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    #[test]
    fn local_first_setup_verifies_proof_and_founding_account() {
        let root = tempfile::tempdir().unwrap();
        let mut request = external("unused");
        request.bearer = None;
        request.jwt = Some(
            jazz::tools::identity::mint_jazz_self_signed_token(
                &[9; 32],
                jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
                &request.app_id,
                3600,
            )
            .unwrap(),
        );
        let (issuer, subject) =
            jazz::tools::unverified_jwt_scope_subject(request.jwt.as_deref().unwrap()).unwrap();
        request.issuer = issuer;
        request.subject = subject.clone();
        request.account_id =
            jazz::account_registry::device_account_id(request.app_id.parse().unwrap(), &subject);
        let account = request.account_id;
        let token = request.jwt.clone();
        let prepared = request.prepare(root.path()).unwrap();
        assert_eq!(prepared.identity.author.account_id(), Some(account));
        let mut forged = external("unused");
        forged.bearer = None;
        forged.jwt = token;
        forged.issuer = jazz::tools::identity::DEVICE_ACCOUNT_ISSUER.into();
        forged.subject = subject;
        assert!(
            forged.prepare(root.path()).is_err(),
            "valid proof cannot select another account"
        );
    }

    /// An app scoped by its endpoint signs its device account's tokens for
    /// that endpoint and founds the account under the app id its backend
    /// named. Admission checks the account against that id, the socket states
    /// it, and nothing else may name it.
    #[test]
    fn a_device_account_founded_under_the_app_id_is_checked_against_it() {
        const SERVER: &str = "https://app.example.com/jazz";
        const APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
        let root = tempfile::tempdir().unwrap();
        let scope = SERVER.to_owned();
        let scope_uuid = *jazz::tools::AppId::from_name(&scope).uuid();
        let jwt = jazz::tools::identity::mint_jazz_self_signed_token(
            &[9; 32],
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            &scope,
            3600,
        )
        .unwrap();
        let (issuer, subject) = jazz::tools::unverified_jwt_scope_subject(&jwt).unwrap();
        let founded = jazz::account_registry::device_account_id(APP.parse().unwrap(), &subject);
        let endpoint_founded = jazz::account_registry::device_account_id(scope_uuid, &subject);
        let request = |account_id, founding: Option<&str>| AccountSessionRequest {
            registry: format!("{SERVER}/apps/{scope_uuid}/accounts"),
            app_id: scope.clone(),
            env: "dev".into(),
            account_id,
            issuer: issuer.clone(),
            subject: subject.clone(),
            jwt: Some(jwt.clone()),
            author_token: None,
            device_account_secret: None,
            bearer: None,
            server_url: Some(SERVER.into()),
            claims: BTreeMap::new(),
            founding: founding.map(str::to_owned),
        };

        let prepared = request(founded, Some(&APP.to_uppercase()))
            .prepare(root.path())
            .unwrap();
        assert_eq!(prepared.identity.author.account_id(), Some(founded));
        let socket = prepared.socket.expect("a socket for the server");
        assert_eq!(socket.founding.as_deref(), Some(APP), "stated canonical");
        assert_eq!(socket.app_id, scope, "its token stays for the endpoint");

        assert!(
            request(endpoint_founded, Some(APP))
                .prepare(root.path())
                .is_err(),
            "an account founded under the endpoint is another account"
        );
        assert!(
            request(founded, None).prepare(root.path()).is_err(),
            "without its founding, the account doesn't follow from the token"
        );
        assert!(
            request(founded, Some("not-an-app-id"))
                .prepare(root.path())
                .is_err(),
            "a founding names an app id"
        );
        // Without one, an endpoint-founded account is admitted as before.
        let prepared = request(endpoint_founded, None)
            .prepare(root.path())
            .unwrap();
        assert_eq!(prepared.socket.unwrap().founding, None);

        // A backend user's account is the backend's: the app id is only its
        // encryption domain, and its socket states no founding.
        let mut external = external("alice");
        external.founding = Some(APP.into());
        let prepared = external.prepare(root.path()).unwrap();
        assert!(prepared.socket.is_none(), "no server in this request");
        let mut external = external_with_server("alice");
        external.founding = Some(APP.into());
        let prepared = external.prepare(root.path()).unwrap();
        assert_eq!(prepared.socket.unwrap().founding, None);
        let mut external = external_with_server("alice");
        external.founding = Some("not-an-app-id".into());
        assert!(external.prepare(root.path()).is_err());
    }

    /// The account's owner record keeps its founding, which its encryption
    /// domain and token renewals use.
    #[test]
    fn begin_account_session_keeps_the_founding_for_its_owner() {
        const SERVER: &str = "https://app.example.com/jazz";
        const APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let scope_uuid = *jazz::tools::AppId::from_name(SERVER).uuid();
        let jwt = jazz::tools::identity::mint_jazz_self_signed_token(
            &[9; 32],
            jazz::tools::identity::DEVICE_ACCOUNT_ISSUER,
            SERVER,
            3600,
        )
        .unwrap();
        let (issuer, subject) = jazz::tools::unverified_jwt_scope_subject(&jwt).unwrap();
        let request = serde_json::json!({
            "registry": format!("{SERVER}/apps/{scope_uuid}/accounts"),
            "app_id": SERVER,
            "env": "dev",
            "account_id": jazz::account_registry::device_account_id(APP.parse().unwrap(), &subject).0.to_string(),
            "issuer": issuer,
            "subject": subject,
            "jwt": jwt,
            "server_url": null,
            "claims": {},
            "founding": APP,
        });
        let request = serde_json::to_vec(&request).unwrap();
        let host = jazz_native_relay_host_new();
        // The host and lease are owned here until their frees below.
        unsafe {
            let lease = jazz_native_relay_host_retain(host, 1);
            let mut out = JazzNativeRelayBytes::EMPTY;
            assert_eq!(
                jazz_native_relay_host_lease_begin_account_session_json(
                    lease,
                    request.as_ptr(),
                    request.len(),
                    root_bytes.as_ptr(),
                    root_bytes.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::Ok
            );
            jazz_native_relay_bytes_free(&mut out);
            {
                let host = (*lease).lock().unwrap();
                let owner = host.account_session_owners.values().next().unwrap();
                assert_eq!(owner.founding.as_deref(), Some(APP));
                assert_eq!(owner.app_id, SERVER);
            }
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    /// A user the backend signed in encrypts under the app id its backend
    /// named, as on the web and Node: its owner keeps it as its encryption
    /// domain.
    #[test]
    fn a_backend_user_keeps_the_app_id_as_its_encryption_domain() {
        const APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let mut request = external("alice");
        request.founding = Some(APP.into());
        let request = serde_json::to_vec(&request).unwrap();
        let host = jazz_native_relay_host_new();
        // The host and lease are owned here until their frees below.
        unsafe {
            let lease = jazz_native_relay_host_retain(host, 1);
            let mut out = JazzNativeRelayBytes::EMPTY;
            assert_eq!(
                jazz_native_relay_host_lease_begin_account_session_json(
                    lease,
                    request.as_ptr(),
                    request.len(),
                    root_bytes.as_ptr(),
                    root_bytes.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::Ok
            );
            jazz_native_relay_bytes_free(&mut out);
            {
                let host = (*lease).lock().unwrap();
                let owner = host.account_session_owners.values().next().unwrap();
                assert_eq!(owner.founding.as_deref(), Some(APP));
            }
            jazz_native_relay_host_lease_free(lease);
            jazz_native_relay_host_free(host);
        }
    }

    #[test]
    fn account_capabilities_are_runtime_owned_and_retired_before_schema_attachment() {
        use jazz::tools::{ColumnType, SchemaBuilder, TableSchemaBuilder};
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();
        let request = serde_json::to_vec(&external("alice")).unwrap();
        let schema = JazzSchema::new(
            &SchemaBuilder::new()
                .table(TableSchemaBuilder::new("notes").column("title", ColumnType::Text))
                .build(),
        )
        .unwrap();
        let schema = serde_json::to_vec(schema.public_schema()).unwrap();
        let host = jazz_native_relay_host_new();
        // All pointers below are owned until their final frees; the ABI test
        // proves lifecycle behavior without inspecting host implementation.
        unsafe {
            let first = jazz_native_relay_host_retain(host, 1);
            let other = jazz_native_relay_host_retain(host, 2);
            let mut out = JazzNativeRelayBytes::EMPTY;
            assert_eq!(
                jazz_native_relay_host_lease_begin_account_session_json(
                    first,
                    request.as_ptr(),
                    request.len(),
                    root_bytes.as_ptr(),
                    root_bytes.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::Ok
            );
            let capability = std::slice::from_raw_parts(out.data, out.len).to_vec();
            jazz_native_relay_bytes_free(&mut out);
            assert_eq!(capability.len(), 32);
            let same_identity =
                serde_json::json!({"bearer": external("alice").bearer, "claims": {"role": "editor"}})
                    .to_string();
            // A user signed in through the app's backend refreshes with the
            // app's bearer only (the backend decides who it is), never a token.
            let other_identity = serde_json::json!({"jwt": "x.bob.x", "claims": {}}).to_string();
            assert_eq!(
                jazz_native_relay_host_lease_refresh_account_session(
                    first,
                    capability.as_ptr(),
                    capability.len(),
                    same_identity.as_ptr(),
                    same_identity.len(),
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_refresh_account_session(
                    first,
                    capability.as_ptr(),
                    capability.len(),
                    other_identity.as_ptr(),
                    other_identity.len(),
                ),
                JazzNativeRelayStatus::LifecycleFailure
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    other,
                    capability.as_ptr(),
                    capability.len(),
                ),
                JazzNativeRelayStatus::InvalidHandle
            );
            assert_eq!(
                jazz_native_relay_host_lease_attach_account_schema_json(
                    other,
                    capability.as_ptr(),
                    capability.len(),
                    schema.as_ptr(),
                    schema.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::InvalidHandle
            );
            assert_eq!(
                jazz_native_relay_host_lease_invalidate_foreground_runtime(first),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_begin_account_session_json(
                    first,
                    request.as_ptr(),
                    request.len(),
                    root_bytes.as_ptr(),
                    root_bytes.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::InvalidHandle
            );
            assert_eq!(
                jazz_native_relay_host_lease_attach_account_schema_json(
                    first,
                    capability.as_ptr(),
                    capability.len(),
                    schema.as_ptr(),
                    schema.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::InvalidHandle
            );
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    first,
                    capability.as_ptr(),
                    capability.len(),
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_begin_account_session_json(
                    other,
                    request.as_ptr(),
                    request.len(),
                    root_bytes.as_ptr(),
                    root_bytes.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::Ok
            );
            let pending = std::slice::from_raw_parts(out.data, out.len).to_vec();
            jazz_native_relay_bytes_free(&mut out);
            assert_eq!(
                jazz_native_relay_host_lease_attach_account_schema_json(
                    other,
                    pending.as_ptr(),
                    pending.len(),
                    schema.as_ptr(),
                    schema.len(),
                    &mut out,
                ),
                JazzNativeRelayStatus::Ok
            );
            let admitted = std::slice::from_raw_parts(out.data, out.len).to_vec();
            jazz_native_relay_bytes_free(&mut out);
            assert_eq!(
                jazz_native_relay_host_lease_refresh_account_session(
                    other,
                    admitted.as_ptr(),
                    admitted.len(),
                    same_identity.as_ptr(),
                    same_identity.len(),
                ),
                JazzNativeRelayStatus::Ok
            );
            assert_eq!(
                jazz_native_relay_host_lease_refresh_account_session(
                    other,
                    admitted.as_ptr(),
                    admitted.len(),
                    other_identity.as_ptr(),
                    other_identity.len(),
                ),
                JazzNativeRelayStatus::LifecycleFailure
            );
            let mut foreground = 0;
            assert_eq!(
                jazz_native_relay_host_lease_open_attached_foreground(
                    first,
                    admitted.as_ptr(),
                    admitted.len(),
                    &mut foreground,
                ),
                JazzNativeRelayStatus::InvalidHandle
            );
            assert_eq!(
                jazz_native_relay_host_lease_open_attached_foreground(
                    other,
                    admitted.as_ptr(),
                    admitted.len(),
                    &mut foreground,
                ),
                JazzNativeRelayStatus::Ok
            );
            let mut closed = false;
            assert_eq!(
                jazz_native_relay_host_lease_close_attached_foreground(
                    other,
                    foreground,
                    &mut closed
                ),
                JazzNativeRelayStatus::Ok
            );
            assert!(closed);
            assert_eq!(
                jazz_native_relay_host_lease_release_account_session(
                    other,
                    admitted.as_ptr(),
                    admitted.len(),
                ),
                JazzNativeRelayStatus::Ok
            );
            jazz_native_relay_host_lease_free(first);
            jazz_native_relay_host_lease_free(other);
            jazz_native_relay_host_free(host);
        }
    }

    /// A device account whose composite key is published signs in with a
    /// composite token, which this runtime can't check (it has no registry to
    /// find the key in): the token's Ed25519 twin proves the account, at
    /// begin and at each renewal, while the socket presents the composite one.
    #[test]
    fn a_composite_token_is_admitted_with_its_ed25519_twin() {
        use jazz::tools::identity::{
            DEVICE_ACCOUNT_ISSUER, mint_jazz_composite_token_at, mint_jazz_self_signed_token_at,
        };
        const SERVER: &str = "https://app.example.com/jazz";
        const APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let root = tempfile::tempdir().unwrap();
        let root_bytes = root.path().to_str().unwrap().as_bytes();

        // Scoped by its app id, and by its endpoint with the app id as founding.
        for (scope, founding) in [(APP, None), (SERVER, Some(APP))] {
            let scope_uuid = *jazz::tools::AppId::from_string(scope)
                .unwrap_or_else(|_| jazz::tools::AppId::from_name(scope))
                .uuid();
            let classical = |seed: u8, audience: &str| {
                mint_jazz_self_signed_token_at(
                    &[seed; 32],
                    DEVICE_ACCOUNT_ISSUER,
                    audience,
                    3600,
                    now,
                )
                .unwrap()
            };
            let ed25519 = classical(9, scope);
            let composite = mint_jazz_composite_token_at(&[9; 32], scope, 3600, now).unwrap();
            let another = mint_jazz_composite_token_at(&[8; 32], scope, 3600, now).unwrap();
            let renewed = mint_jazz_composite_token_at(&[9; 32], scope, 3600, now + 1).unwrap();
            let (issuer, subject) = jazz::tools::unverified_jwt_scope_subject(&composite).unwrap();
            let account = jazz::account_registry::device_account_id(APP.parse().unwrap(), &subject);
            // Neither another account's proof nor one for another app will do.
            let refused = [
                None,
                Some(classical(8, scope)),
                Some(classical(9, "https://other.example.com")),
                Some(composite.clone()),
            ];

            let host = jazz_native_relay_host_new();
            // The host and lease are owned here until their frees below.
            unsafe {
                let lease = jazz_native_relay_host_retain(host, 1);
                let begin = |jwt: &str, author_token: Option<&str>| {
                    let mut request = serde_json::json!({
                        "registry": format!("{SERVER}/apps/{scope_uuid}/accounts"),
                        "app_id": scope,
                        "env": "dev",
                        "account_id": account.0.to_string(),
                        "issuer": issuer,
                        "subject": subject,
                        "jwt": jwt,
                        "server_url": SERVER,
                        "claims": {},
                    });
                    if let Some(founding) = founding {
                        request["founding"] = founding.into();
                    }
                    if let Some(author_token) = author_token {
                        request["author_token"] = author_token.into();
                    }
                    let request = serde_json::to_vec(&request).unwrap();
                    let mut out = JazzNativeRelayBytes::EMPTY;
                    let status = jazz_native_relay_host_lease_begin_account_session_json(
                        lease,
                        request.as_ptr(),
                        request.len(),
                        root_bytes.as_ptr(),
                        root_bytes.len(),
                        &mut out,
                    );
                    let capability = (status == JazzNativeRelayStatus::Ok).then(|| {
                        <[u8; 32]>::try_from(std::slice::from_raw_parts(out.data, out.len)).unwrap()
                    });
                    jazz_native_relay_bytes_free(&mut out);
                    capability.ok_or(status)
                };
                for proof in &refused {
                    assert_eq!(
                        begin(&composite, proof.as_deref()),
                        Err(JazzNativeRelayStatus::LifecycleFailure)
                    );
                }
                assert_eq!(
                    begin(&another, Some(&ed25519)),
                    Err(JazzNativeRelayStatus::LifecycleFailure),
                    "both tokens name the same account"
                );
                let capability = begin(&composite, Some(&ed25519)).unwrap();
                let presented = || {
                    let host = (*lease).lock().unwrap();
                    let pending = host.pending_private_sessions.values().next().unwrap();
                    pending.socket.as_ref().unwrap().bearer.clone()
                };
                assert_eq!(presented(), composite, "the core gets the composite token");

                let refresh = |jwt: &str, author_token: Option<&str>| {
                    let mut request = serde_json::json!({ "jwt": jwt, "claims": {} });
                    if let Some(author_token) = author_token {
                        request["author_token"] = author_token.into();
                    }
                    let request = serde_json::to_vec(&request).unwrap();
                    jazz_native_relay_host_lease_refresh_account_session(
                        lease,
                        capability.as_ptr(),
                        capability.len(),
                        request.as_ptr(),
                        request.len(),
                    )
                };
                for proof in &refused {
                    assert_eq!(
                        refresh(&renewed, proof.as_deref()),
                        JazzNativeRelayStatus::LifecycleFailure
                    );
                }
                assert_eq!(
                    refresh(&another, Some(&ed25519)),
                    JazzNativeRelayStatus::LifecycleFailure
                );
                assert_eq!(presented(), composite, "a refused renewal changes nothing");
                assert_eq!(refresh(&renewed, Some(&ed25519)), JazzNativeRelayStatus::Ok);
                assert_eq!(presented(), renewed);

                jazz_native_relay_host_lease_free(lease);
                jazz_native_relay_host_free(host);
            }
        }
    }
}
