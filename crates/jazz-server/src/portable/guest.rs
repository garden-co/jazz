//! Admitting a local-first guest by its own proof: a self-signed token
//! (`jwt_token` in a socket's prelude) that proves the guest holds the key
//! its identity derives from, for one audience, until its `exp`.
//!
//! The steps, in the order every host takes them:
//!
//! 1. [`self_signed_issuer`]: only a Jazz self-signed proof is verified by a
//!    core; any other bearer token is refused ([`external_jwt_refused`]).
//! 2. [`guest_audience`]: the audience the proof must name: the app id, or
//!    the one the app's backend states (on its credential).
//! 3. [`self_signed_session`]: verify the proof at `now`; the session it
//!    proves.
//! 4. [`enrolled_account`]: the account the peer's identity names.
//! 5. [`founding_command`]: a local-first guest's first admission founds
//!    its account (idempotently afterwards).
//! 6. The registry's assignment of the guest ([`principal_of`]) must be
//!    that account ([`bind_account`]); then the session must be the peer
//!    the prelude named
//!    ([`crate::portable::session::ws_validate_session_identity`]).
//!
//! [`admit_guest`] takes them all over a [`Storage`] the host holds (a
//! Durable Object core). A host that reaches its registry another way
//! (native's owner thread) composes the same steps in the same order.

use jazz::account_registry::{AccountCommand, AccountId, Principal};
use jazz::ids::AuthorSubject;
use jazz::storage::Storage;
use jazz::tools::identity;
use jazz::tools::transport_error::UnauthenticatedResponse;
use jazz::tools::{AppId, AuthMode, Session};

use crate::portable::accounts::{self, RegistryError};
use crate::portable::device_account_keys;

/// Why a guest was not admitted.
#[derive(Debug)]
pub enum GuestRefusal {
    /// The proof, or the audience it is checked against, did not
    /// authenticate.
    Unauthenticated(UnauthenticatedResponse),
    /// Authenticated, but not as the peer it names, or not as an enrolled
    /// account.
    Denied(String),
    /// The registry refused the guest, or could not be read or written.
    Registry(RegistryError),
    /// The app's stage no longer accepts this Ed25519-only proof.
    PostQuantumRequired,
}

impl std::fmt::Display for GuestRefusal {
    /// As a native core words the refusal on the wire, except that an
    /// unavailable registry also says why.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unauthenticated(error) => f.write_str(
                &serde_json::to_string(error)
                    .unwrap_or_else(|_| "authentication failed".to_owned()),
            ),
            Self::Denied(message) => f.write_str(message),
            Self::Registry(error) => write!(f, "{error}"),
            Self::PostQuantumRequired => f.write_str(POST_QUANTUM_REFUSAL_MESSAGE),
        }
    }
}

impl std::error::Error for GuestRefusal {}

impl From<UnauthenticatedResponse> for GuestRefusal {
    fn from(error: UnauthenticatedResponse) -> Self {
        Self::Unauthenticated(error)
    }
}

impl From<RegistryError> for GuestRefusal {
    fn from(error: RegistryError) -> Self {
        Self::Registry(error)
    }
}

impl From<&str> for GuestRefusal {
    fn from(message: &str) -> Self {
        Self::Denied(message.to_owned())
    }
}

/// The Jazz self-signed issuer a token names (local-first or anonymous),
/// read without verifying it: whether a core verifies the token itself.
pub fn self_signed_issuer(token: &str) -> Option<&'static str> {
    use base64::Engine as _;
    let parts: Vec<&str> = token.splitn(3, '.').collect();
    if parts.len() != 3 {
        return None;
    }
    let claims_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(parts[1])
        .ok()?;
    #[derive(serde::Deserialize)]
    struct IssOnly {
        iss: Option<String>,
    }
    let claims = serde_json::from_slice::<IssOnly>(&claims_bytes).ok()?;
    match claims.iss.as_deref() {
        Some(identity::DEVICE_ACCOUNT_ISSUER) => Some(identity::DEVICE_ACCOUNT_ISSUER),
        Some(identity::ANONYMOUS_ISSUER) => Some(identity::ANONYMOUS_ISSUER),
        _ => None,
    }
}

/// The refusal of a bearer token that is not a Jazz self-signed proof: the
/// app's backend verifies its users' tokens and acts for them.
pub fn external_jwt_refused() -> UnauthenticatedResponse {
    UnauthenticatedResponse::disabled(
        "A core verifies no external JWTs: sign users in through your app's backend (createJazz)",
    )
}

/// The audience a guest's proof is verified against: `app_id`, or the
/// audience the app's backend `stated` (a browser client without an app id
/// signs for the endpoint it syncs with, which only that endpoint's backend
/// knows). A stated audience counts only on the backend's credential:
/// `backend_vouched` checks it (only when one is stated), answering native's
/// backend-secret refusal wording on failure.
pub fn guest_audience(
    stated: Option<&str>,
    app_id: AppId,
    backend_vouched: impl FnOnce() -> Result<(), &'static str>,
) -> Result<String, UnauthenticatedResponse> {
    let Some(audience) = stated else {
        return Ok(app_id.to_string());
    };
    let audience = Some(audience.trim())
        .filter(|audience| !audience.is_empty())
        .ok_or_else(|| UnauthenticatedResponse::invalid("Invalid device account audience"))?;
    backend_vouched().map_err(|message| {
        UnauthenticatedResponse::invalid(match message {
            "Invalid backend secret" => message,
            _ => "A device account audience must be vouched for with the backend secret",
        })
    })?;
    Ok(audience.to_owned())
}

/// The namespace a local-first guest's account is founded in: the app id
/// the app's backend `stated` (`local_first_founding`: a browser signs its
/// proof for the endpoint it syncs with and founds its account under the
/// app id its backend told it), or else the `audience` its proof was
/// verified against, as before. A stated founding counts only on the
/// backend's credential (`backend_vouched`, as for [`guest_audience`]) and
/// only when it names this app (`app_id`): a core founds no account in
/// another app's namespace on a client's word.
pub fn guest_founding(
    stated: Option<&str>,
    audience: &str,
    app_id: AppId,
    backend_vouched: impl FnOnce() -> Result<(), &'static str>,
) -> Result<String, UnauthenticatedResponse> {
    let Some(founding) = stated else {
        return Ok(audience.to_owned());
    };
    let founding = Some(founding.trim())
        .filter(|founding| !founding.is_empty())
        .ok_or_else(|| {
            UnauthenticatedResponse::invalid("Invalid device account founding app id")
        })?;
    backend_vouched().map_err(|message| {
        UnauthenticatedResponse::invalid(match message {
            "Invalid backend secret" => message,
            _ => "A device account founding app id must be vouched for with the backend secret",
        })
    })?;
    if accounts::device_account_founding_app(founding) != app_id {
        return Err(UnauthenticatedResponse::invalid(
            "local_first_founding must name this app's id",
        ));
    }
    Ok(app_id.to_string())
}

/// The message an Ed25519-only sign-in the stage refuses is closed with; it
/// starts with the refusal's code.
pub const POST_QUANTUM_REFUSAL_MESSAGE: &str = "post_quantum_required: this app accepts only post-quantum sign-in for this account; update the app";

/// Verify a self-signed proof of `issuer` (from [`self_signed_issuer`]) for
/// `audience` at `now_seconds` (Unix): the session it proves, before any
/// account is bound to it.
pub fn self_signed_session(
    token: &str,
    issuer: &'static str,
    audience: &str,
    now_seconds: u64,
) -> Result<Session, UnauthenticatedResponse> {
    self_signed_session_with_key(token, issuer, audience, now_seconds, None)
}

/// [`self_signed_session`] that also takes a composite token, checked against
/// `published_key` (refused as an unknown key without one).
pub fn self_signed_session_with_key(
    token: &str,
    issuer: &'static str,
    audience: &str,
    now_seconds: u64,
    published_key: Option<&[u8]>,
) -> Result<Session, UnauthenticatedResponse> {
    let verified = identity::verify_self_signed_proof_with_key_at(
        token,
        &identity::SelfSignedCheck::at(audience, now_seconds).with_key(published_key),
    )
    .map_err(|message| {
        if message.starts_with("token expired:") {
            UnauthenticatedResponse::expired("JWT has expired")
        } else {
            UnauthenticatedResponse::invalid(message)
        }
    })?;
    let auth_mode = match issuer {
        identity::ANONYMOUS_ISSUER => AuthMode::Anonymous,
        _ => AuthMode::DeviceAccount,
    };
    Ok(Session {
        account_id: None,
        issuer: verified.issuer.to_owned(),
        user_id: verified.user_id,
        // The verified key proves the issuer-scoped subject above; it is
        // transport proof material, not an application policy claim. In
        // particular, fresh anonymous proofs intentionally share the same
        // empty policy binding.
        claims: serde_json::Value::Object(serde_json::Map::new()),
        auth_mode,
    })
}

/// The subject to look a composite token's published key up by.
pub fn composite_subject(token: &str) -> Option<String> {
    (identity::self_signed_token_mechanism(token) == identity::SignInMechanism::Composite)
        .then(|| identity::composite_token_claimed_subject(token).ok())
        .flatten()
}

/// The account a guest's peer identity names: a guest is admitted only as
/// an enrolled account.
pub fn enrolled_account(peer_identity: AuthorSubject) -> Result<AccountId, &'static str> {
    peer_identity
        .account_id()
        .ok_or("public sessions require an enrolled account identity")
}

/// The registry principal a verified session is.
pub fn principal_of(session: &Session) -> Principal {
    Principal {
        issuer: session.issuer.clone(),
        subject: session.user_id.clone(),
    }
}

/// What a guest's admission runs in the registry before it looks the guest
/// up: a local-first guest founds its account in the namespace `founding`
/// names ([`guest_founding`]: the app id its backend stated, or the audience
/// its proof was verified against). A no-op once founded in that
/// namespace; an identity founded in another is refused
/// (`AlreadyAssigned`). Nothing for any other issuer.
pub fn founding_command(principal: &Principal, founding: &str) -> Option<AccountCommand> {
    (principal.issuer == identity::DEVICE_ACCOUNT_ISSUER).then(|| {
        AccountCommand::FoundDeviceAccount {
            principal: principal.clone(),
            app: *accounts::device_account_founding_app(founding).uuid(),
        }
    })
}

/// Bind `account`, the one the peer names, to `session` once the registry
/// `assigned` the session's principal to it.
pub fn bind_account(
    session: &mut Session,
    account: AccountId,
    assigned: AccountId,
) -> Result<(), &'static str> {
    if assigned != account {
        return Err("account does not match authenticated identity assignment");
    }
    session.account_id = Some(account);
    Ok(())
}

/// Admit a guest by its own proof (`token`) as `peer_identity`, over the
/// registry kept in `storage` (opened with [`accounts::open`]), at
/// `now_seconds` (Unix): the session to serve it as, its account bound.
///
/// For a host that admits guests only on the app's backend credential,
/// verified before (a Durable Object core): the audience is the one the
/// backend `stated_audience`, or `app_id`. Its account is founded in the
/// app id the backend `stated_founding` ([`guest_founding`]), or the
/// audience's namespace. A first admission founds the guest's account
/// unless that namespace is not the app's and the app `encrypts`
/// ([`accounts::refuse_foreign_founding`]).
#[allow(clippy::too_many_arguments)]
pub async fn admit_guest(
    storage: &Storage<impl jazz::storage::SqlConnection + Send>,
    token: &str,
    peer_identity: AuthorSubject,
    stated_audience: Option<&str>,
    stated_founding: Option<&str>,
    app_id: AppId,
    now_seconds: u64,
    encrypts: &dyn Fn() -> bool,
) -> Result<Session, GuestRefusal> {
    let issuer = self_signed_issuer(token).ok_or_else(external_jwt_refused)?;
    let audience = guest_audience(stated_audience, app_id, || Ok(()))?;
    let founding = guest_founding(stated_founding, &audience, app_id, || Ok(()))?;
    let published_key = match composite_subject(token) {
        Some(subject) => device_account_keys::published_key(storage, &subject)
            .await?
            .and_then(|key| key.bytes()),
        None => None,
    };
    let mut session = self_signed_session_with_key(
        token,
        issuer,
        &audience,
        now_seconds,
        published_key.as_deref(),
    )?;
    let account = enrolled_account(peer_identity)?;
    let principal = principal_of(&session);
    if !device_account_keys::stage_admits(
        storage,
        &principal,
        identity::self_signed_token_mechanism(token),
    )
    .await?
    {
        return Err(GuestRefusal::PostQuantumRequired);
    }
    if let Some(command) = founding_command(&principal, &founding) {
        accounts::refuse_foreign_founding(
            *app_id.uuid(),
            *accounts::device_account_founding_app(&founding).uuid(),
            encrypts,
        )?;
        accounts::execute(storage, &command).await?;
    }
    let assignment = accounts::login(storage, &principal).await?;
    bind_account(&mut session, account, assignment.account)?;
    crate::portable::session::ws_validate_session_identity(&session, peer_identity)
        .map_err(GuestRefusal::Denied)?;
    Ok(session)
}

#[cfg(test)]
mod tests {
    //! On both store owners #6064's registry tests use: the native SQLite
    //! owner and the emulated Durable Object SQL.

    use super::*;
    use jazz::storage::SqlConnection;
    use jazz::tools::transport_error::UnauthenticatedCode;

    const NOW: u64 = 1_700_000_000;
    const TTL: u64 = 3600;

    fn app() -> AppId {
        AppId::from_name("guest-admission-test")
    }

    fn open_registry<C: SqlConnection + Send>(storage: Storage<C>) -> Storage<C> {
        jazz::db::block_on(accounts::open(&storage)).unwrap();
        // These tests sign device accounts in with Ed25519 alone, which a new
        // app's first founding would answer with "refuse": keep "accept", as
        // an app keeping older clients sets it.
        jazz::db::block_on(crate::portable::device_account_keys::set_classical_keys(
            &storage,
            crate::portable::device_account_keys::ClassicalKeys::Accept,
            true,
        ))
        .unwrap();
        storage
    }

    fn seed(byte: u8) -> [u8; 32] {
        [byte; 32]
    }

    fn proof(seed: &[u8; 32], audience: &str) -> String {
        identity::mint_jazz_self_signed_token_at(
            seed,
            identity::DEVICE_ACCOUNT_ISSUER,
            audience,
            TTL,
            NOW,
        )
        .unwrap()
    }

    fn subject(seed: &[u8; 32]) -> String {
        identity::derive_user_id(seed).to_string()
    }

    /// The peer identity a guest's client names: its local-first author,
    /// with the account founded in `audience`'s namespace.
    fn peer(seed: &[u8; 32], audience: &str) -> AuthorSubject {
        let subject = subject(seed);
        AuthorSubject::reserved(identity::DEVICE_ACCOUNT_ISSUER, &subject)
            .unwrap()
            .with_account(jazz::account_registry::device_account_id(
                *accounts::device_account_founding_app(audience).uuid(),
                &subject,
            ))
    }

    fn unauthenticated(refusal: GuestRefusal) -> UnauthenticatedResponse {
        match refusal {
            GuestRefusal::Unauthenticated(error) => error,
            other => panic!("expected an authentication refusal, got {other:?}"),
        }
    }

    fn denied(refusal: GuestRefusal) -> String {
        match refusal {
            GuestRefusal::Denied(message) => message,
            other => panic!("expected a denial, got {other:?}"),
        }
    }

    /// A valid proof founds the guest's account on its first admission and
    /// is served as that account, a local-first session without policy
    /// claims of its own; it is admitted the same way again.
    #[test]
    fn a_valid_proof_is_admitted_and_founds_its_account() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let guest = seed(1);
            let peer = peer(&guest, &app.to_string());
            for _ in 0..2 {
                let session = jazz::db::block_on(admit_guest(
                    &storage,
                    &proof(&guest, &app.to_string()),
                    peer,
                    None,
                    None,
                    app,
                    NOW,
                    &|| false,
                ))
                .unwrap_or_else(|error| panic!("{name}: {error}"));
                assert_eq!(session.account_id, peer.account_id(), "{name}");
                assert_eq!(session.issuer, identity::DEVICE_ACCOUNT_ISSUER, "{name}");
                assert_eq!(session.user_id, subject(&guest), "{name}");
                assert_eq!(session.auth_mode, AuthMode::DeviceAccount, "{name}");
                assert_eq!(session.author_subject().unwrap(), peer, "{name}");
            }
            let principal = Principal {
                issuer: identity::DEVICE_ACCOUNT_ISSUER.into(),
                subject: subject(&guest),
            };
            assert_eq!(
                Some(
                    jazz::db::block_on(accounts::login(&storage, &principal))
                        .unwrap()
                        .account
                ),
                peer.account_id(),
                "{name}: the founding is durable"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A guest founded before (by `found-local-first`, or an earlier
    /// admission on another core of the app) is admitted as its account.
    #[test]
    fn a_founder_is_admitted() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let guest = seed(2);
            let peer = peer(&guest, &app.to_string());
            jazz::db::block_on(accounts::found_device_account(
                &storage,
                serde_json::from_value(serde_json::json!({
                    "identity": { "issuer": identity::DEVICE_ACCOUNT_ISSUER, "subject": subject(&guest) },
                }))
                .unwrap(),
                *app.uuid(),
            ))
            .unwrap();
            let session = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, &app.to_string()),
                peer,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(session.account_id, peer.account_id(), "{name}");
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// The audience the app's backend states replaces the app id: the
    /// proof must name it, and it namespaces the founder's account.
    #[test]
    fn a_stated_audience_is_verified_and_namespaces_the_account() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let endpoint = "https://app.example/jazz";
            let guest = seed(3);
            let peer = peer(&guest, endpoint);
            let session = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, endpoint),
                peer,
                Some(endpoint),
                None,
                app(),
                NOW,
                &|| false,
            ))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(session.account_id, peer.account_id(), "{name}");

            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, endpoint),
                peer,
                Some("  "),
                None,
                app(),
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                unauthenticated(refused).message,
                "Invalid device account audience",
                "{name}"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A browser's proof is for its endpoint, and the backend states the
    /// app id its account is founded under: the proof is verified for the
    /// endpoint and the account founded in the app's namespace, also by an
    /// app that encrypts (a Durable Object core admits it as native does).
    /// A founding naming another app, or an empty one, founds nothing.
    #[test]
    fn a_stated_founding_founds_an_endpoint_proof_under_the_app_id() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let endpoint = "https://app.example/jazz";
            let app_id = app().to_string();
            let guest = seed(9);
            let founder = peer(&guest, &app_id);
            let session = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, endpoint),
                founder,
                Some(endpoint),
                Some(&app_id),
                app(),
                NOW,
                &|| true,
            ))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(session.account_id, founder.account_id(), "{name}");

            for (founding, message) in [
                (
                    AppId::from_name("another-app").to_string(),
                    "local_first_founding must name this app's id",
                ),
                (" ".to_owned(), "Invalid device account founding app id"),
            ] {
                let other = seed(10);
                let refused = jazz::db::block_on(admit_guest(
                    &storage,
                    &proof(&other, endpoint),
                    peer(&other, &app_id),
                    Some(endpoint),
                    Some(&founding),
                    app(),
                    NOW,
                    &|| true,
                ))
                .unwrap_err();
                assert_eq!(unauthenticated(refused).message, message, "{name}");
            }
            assert!(
                jazz::db::block_on(accounts::login(
                    &storage,
                    &Principal {
                        issuer: identity::DEVICE_ACCOUNT_ISSUER.to_owned(),
                        subject: subject(&seed(10)),
                    },
                ))
                .is_err(),
                "{name}: nothing founded"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A proof whose signature does not verify, or that names no Jazz
    /// self-signed issuer, authenticates nothing; nothing is founded.
    #[test]
    fn a_forged_proof_is_refused() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let guest = seed(4);
            let peer = peer(&guest, &app.to_string());
            let valid = proof(&guest, &app.to_string());
            let (signed, signature) = valid.rsplit_once('.').unwrap();
            let other_signature = proof(&seed(5), &app.to_string())
                .rsplit_once('.')
                .unwrap()
                .1
                .to_owned();
            assert_ne!(signature, other_signature);
            let forged = format!("{signed}.{other_signature}");
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &forged,
                peer,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                unauthenticated(refused).code,
                UnauthenticatedCode::Invalid,
                "{name}"
            );

            let refused = jazz::db::block_on(admit_guest(
                &storage,
                "a.b.c",
                peer,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                unauthenticated(refused),
                external_jwt_refused(),
                "{name}: not a self-signed proof"
            );

            let principal = Principal {
                issuer: identity::DEVICE_ACCOUNT_ISSUER.into(),
                subject: subject(&guest),
            };
            assert!(
                jazz::db::block_on(accounts::login(&storage, &principal)).is_err(),
                "{name}: a refused proof founds nothing"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A proof is refused once its `exp` passed, as expired.
    #[test]
    fn an_expired_proof_is_refused() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let guest = seed(6);
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, &app.to_string()),
                peer(&guest, &app.to_string()),
                None,
                None,
                app,
                NOW + TTL + 1,
                &|| false,
            ))
            .unwrap_err();
            let refused = unauthenticated(refused);
            assert_eq!(refused.code, UnauthenticatedCode::Expired, "{name}");
            assert_eq!(refused.message, "JWT has expired", "{name}");
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A proof signed for another app, or another audience than the one
    /// the backend states, is refused.
    #[test]
    fn a_wrong_audience_or_app_is_refused() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let guest = seed(7);
            let other = AppId::from_name("another-app").to_string();
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, &other),
                peer(&guest, &other),
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                unauthenticated(refused).code,
                UnauthenticatedCode::Invalid,
                "{name}: another app"
            );

            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, "https://app.example/jazz"),
                peer(&guest, "https://other.example/jazz"),
                Some("https://other.example/jazz"),
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                unauthenticated(refused).code,
                UnauthenticatedCode::Invalid,
                "{name}: another stated audience"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A guest is served only as the account the registry assigned it: a
    /// peer naming another account, or none, or another user, is refused;
    /// so is a guest already founded in another namespace.
    #[test]
    fn an_account_mismatch_is_refused() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let audience = app.to_string();
            let guest = seed(8);
            let token = proof(&guest, &audience);

            let elsewhere = peer(&guest, "another-namespace");
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &token,
                elsewhere,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                denied(refused),
                "account does not match authenticated identity assignment",
                "{name}"
            );

            let someone_else = peer(&seed(9), &audience);
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &token,
                someone_else,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                denied(refused),
                "account does not match authenticated identity assignment",
                "{name}: another user's account"
            );

            let unenrolled =
                AuthorSubject::reserved(identity::DEVICE_ACCOUNT_ISSUER, &subject(&guest)).unwrap();
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &token,
                unenrolled,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert_eq!(
                denied(refused),
                "public sessions require an enrolled account identity",
                "{name}"
            );

            // Founded under the app id above; a proof for another audience
            // cannot found it again elsewhere.
            let endpoint = "https://app.example/jazz";
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, endpoint),
                peer(&guest, endpoint),
                Some(endpoint),
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert!(
                matches!(
                    refused,
                    GuestRefusal::Registry(RegistryError::Decision(
                        jazz::account_registry::AccountError::AlreadyAssigned
                    ))
                ),
                "{name}: {refused:?}"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// An anonymous proof verifies, but founds no account: it is not
    /// admitted as one.
    #[test]
    fn an_anonymous_proof_is_not_an_account() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let app = app();
            let guest = seed(10);
            let token = identity::mint_jazz_self_signed_token_at(
                &guest,
                identity::ANONYMOUS_ISSUER,
                &app.to_string(),
                TTL,
                NOW,
            )
            .unwrap();
            let peer = AuthorSubject::reserved(identity::ANONYMOUS_ISSUER, &subject(&guest))
                .unwrap()
                .with_account(jazz::account_registry::AccountId(uuid::Uuid::from_u128(1)));
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &token,
                peer,
                None,
                None,
                app,
                NOW,
                &|| false,
            ))
            .unwrap_err();
            assert!(
                matches!(
                    refused,
                    GuestRefusal::Registry(RegistryError::Decision(
                        jazz::account_registry::AccountError::NotAssigned
                    ))
                ),
                "{name}: {refused:?}"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A stated audience counts only on the backend's word, refused in
    /// native's wording otherwise; without one the app id is the audience
    /// and the backend is not asked.
    #[test]
    fn a_stated_audience_needs_the_backend() {
        let app = app();
        assert_eq!(
            guest_audience(None, app, || panic!("not asked")).unwrap(),
            app.to_string()
        );
        assert_eq!(
            guest_audience(Some(" https://app.example "), app, || Ok(())).unwrap(),
            "https://app.example"
        );
        assert_eq!(
            guest_audience(Some("https://app.example"), app, || Err(
                "Invalid backend secret"
            ))
            .unwrap_err()
            .message,
            "Invalid backend secret"
        );
        assert_eq!(
            guest_audience(Some("https://app.example"), app, || Err(
                "Backend secret required"
            ))
            .unwrap_err()
            .message,
            "A device account audience must be vouched for with the backend secret"
        );
    }

    /// An encrypting app serves only accounts founded for its own app id: a
    /// guest whose proof names another audience is refused its first
    /// admission and its account is not founded, while one of the app's own
    /// namespace, and any guest of an app that does not encrypt, are
    /// admitted.
    #[test]
    fn an_encrypting_app_does_not_found_a_guest_for_another_audience() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let endpoint = "https://other.example/jazz";
            let guest = seed(9);
            let peer = peer(&guest, endpoint);
            let refused = jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, endpoint),
                peer,
                Some(endpoint),
                None,
                app(),
                NOW,
                &|| true,
            ))
            .unwrap_err();
            assert_eq!(
                denied(refused),
                "an app that encrypts columns serves device accounts founded for its own app id only",
                "{name}"
            );
            let principal = Principal {
                issuer: identity::DEVICE_ACCOUNT_ISSUER.into(),
                subject: subject(&guest),
            };
            jazz::db::block_on(accounts::login(&storage, &principal))
                .expect_err("nothing was founded");

            let own = peer_own(&guest);
            jazz::db::block_on(admit_guest(
                &storage,
                &proof(&guest, &app().to_string()),
                own,
                None,
                None,
                app(),
                NOW,
                &|| true,
            ))
            .unwrap_or_else(|error| panic!("{name}: its own namespace: {error}"));
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
        let storage = open_registry(Storage::open_in_memory().unwrap());
        let guest = seed(10);
        let endpoint = "https://other.example/jazz";
        jazz::db::block_on(admit_guest(
            &storage,
            &proof(&guest, endpoint),
            peer(&guest, endpoint),
            Some(endpoint),
            None,
            app(),
            NOW,
            &|| false,
        ))
        .expect("an app without encryption serves it");
    }

    fn peer_own(guest: &[u8; 32]) -> AuthorSubject {
        peer(guest, &app().to_string())
    }
}
