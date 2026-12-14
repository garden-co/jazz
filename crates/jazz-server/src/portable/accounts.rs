//! One application's account registry and its admin HTTP routes
//! (`/apps/{id}/admin/accounts/*`), over a [`Storage`] any host gives it.
//!
//! The registry is kept as its current state in host tables of the app's
//! store. Nothing is cached: a login is one primary-key read of committed
//! state, and a command reads what it needs, decides and writes in one
//! [`Storage::scope`] that is durable when the scope's owner commits. A
//! second owner of the same store cannot decide from stale state.
//!
//! The routes are split the same way: what a host does (extract the
//! request, check the secret [`AccountRoute::authority`] names, carry the
//! reply) stays with it; validation, the registry calls and the mapping of
//! their outcome to a status and body are here. A host that holds the
//! store calls [`serve`] (or the typed route functions); one that reaches
//! the registry another way (native's owner thread) composes the same
//! pieces in the same order.

use jazz::account_registry::{
    self, AccountCommand, AccountCommandResult, AccountError, AccountId, AccountState, Assignment,
    LinkIntent, Principal,
};
use jazz::storage::{OptionalExtension, SqlConnection, SqlError, Storage, ToSql};
use jazz::tools::identity::{
    DeviceAccountKeyPublish, SignInMechanism, VerifiedDeviceAccountKeyPublish,
};

use crate::portable::device_account_keys::{self, ClassicalKeys, PublishOutcome, PublishedKey};
use crate::portable::encryption_settings;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The tables, created by the registry's first open. Principals keep their
/// exact issuer and subject text; ids are 16 uuid bytes.
const CREATE: &str = "
CREATE TABLE IF NOT EXISTS _jazz_host_account_identities (
    issuer TEXT NOT NULL,
    subject TEXT NOT NULL,
    account BLOB NOT NULL,
    active INTEGER NOT NULL,
    manage_identities INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    PRIMARY KEY (issuer, subject)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _jazz_host_account_identities_by_account
    ON _jazz_host_account_identities (account);
CREATE TABLE IF NOT EXISTS _jazz_host_account_links (
    nonce BLOB PRIMARY KEY,
    account BLOB NOT NULL,
    approver_issuer TEXT NOT NULL,
    approver_subject TEXT NOT NULL,
    approver_generation INTEGER NOT NULL,
    candidate_issuer TEXT NOT NULL,
    candidate_subject TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    completed INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS _jazz_host_account_links_open_by_expiry
    ON _jazz_host_account_links (expires_at) WHERE completed = 0;
CREATE TABLE IF NOT EXISTS _jazz_host_account_session_revocations (
    issuer TEXT NOT NULL,
    subject TEXT NOT NULL,
    revoked_before_ms INTEGER NOT NULL,
    PRIMARY KEY (issuer, subject)
) WITHOUT ROWID;
";

/// Outcome of an atomic login-or-register decision; creation is reported only
/// after its durable boundary so owners can notify admission observers once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoginOrRegisterResult {
    pub assignment: Assignment,
    pub created: bool,
}

/// Registry denial or an unavailable/corrupt durable authority.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    /// A valid request did not meet registry preconditions.
    #[error(transparent)]
    Decision(#[from] AccountError),
    /// The store could not be read or written; the outcome of a write that
    /// fails this way is unknown until the next read.
    #[error("account registry unavailable: {0}")]
    Unavailable(String),
}

/// How long a session revocation mark is kept. A mark only refuses an
/// admission whose `authenticatedAt` is older than it, and an admission
/// states the time its own `authenticate` started, seconds before: live
/// sessions are ended when the mark is recorded, not from the table. A day
/// covers that and any clock skew between backend instances many times over.
pub const REVOCATION_MARK_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;

/// Create the registry's tables in `storage` if they are missing. Reads
/// nothing; run it once before the other operations.
pub async fn open(storage: &Storage<impl SqlConnection + Send>) -> Result<(), RegistryError> {
    storage
        .scope("jazz_account_registry_open", create_tables)
        .await
        .map_err(unavailable)
}

pub(crate) async fn create_tables(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<(), jazz::db::Error> {
    storage.execute_batch(CREATE).await.map_err(storage_error)?;
    storage
        .execute_batch(super::device_account_keys::CREATE)
        .await
        .map_err(storage_error)
}

/// Resolve current admission from committed state.
pub async fn login(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
) -> Result<Assignment, RegistryError> {
    account_registry::login(&mut Sql(storage), principal).await
}

/// Atomically resolve an external identity or durably create its first
/// assignment, as `new_account` (called only when one is created). Only an
/// unassigned identity may register; revocation is never undone.
pub async fn login_or_register(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
    new_account: impl FnOnce() -> AccountId,
) -> Result<LoginOrRegisterResult, RegistryError> {
    login_or_register_by(
        principal,
        new_account,
        async |principal| login(storage, principal).await,
        async |command| execute(storage, command).await,
    )
    .await
}

/// [`login_or_register`] over a host's own `login` and `execute` (native
/// reads committed state on its read connection and writes on the store's
/// thread).
pub(crate) async fn login_or_register_by(
    principal: &Principal,
    new_account: impl FnOnce() -> AccountId,
    login: impl AsyncFnOnce(&Principal) -> Result<Assignment, RegistryError>,
    execute: impl AsyncFnOnce(&AccountCommand) -> Result<AccountCommandResult, RegistryError>,
) -> Result<LoginOrRegisterResult, RegistryError> {
    principal.validate(false)?;
    match login(principal).await {
        Ok(assignment) => Ok(LoginOrRegisterResult {
            assignment,
            created: false,
        }),
        Err(RegistryError::Decision(AccountError::NotAssigned)) => {
            let result = execute(&AccountCommand::Register {
                principal: principal.clone(),
                account: new_account(),
            })
            .await?;
            Ok(LoginOrRegisterResult {
                assignment: assignment_of(result),
                created: true,
            })
        }
        Err(error) => Err(error),
    }
}

/// Decide and write in one scope: the result is kept when it returns `Ok`,
/// and a refused or failed command writes nothing.
pub async fn execute(
    storage: &Storage<impl SqlConnection + Send>,
    command: &AccountCommand,
) -> Result<AccountCommandResult, RegistryError> {
    storage
        .scope("jazz_account_registry_command", async |storage| {
            apply_command(storage, command).await
        })
        .await
        .map_err(unavailable)?
}

/// Apply inside the caller's transaction. Storage failures roll it back, while
/// a registry decision is returned to the caller after the scope closes.
pub(crate) async fn apply_command(
    storage: &Storage<impl SqlConnection + Send>,
    command: &AccountCommand,
) -> Result<Result<AccountCommandResult, RegistryError>, jazz::db::Error> {
    match account_registry::apply(&mut Sql(storage), command).await {
        Err(RegistryError::Unavailable(error)) => Err(storage_error(error)),
        decided => Ok(decided),
    }
}

/// Record that `principal`'s sessions authenticated before `before_ms`
/// (Unix milliseconds, the app backend's clock) are revoked. A later mark
/// never moves back: the stored mark is the latest one given. Returns the
/// mark now in force. Kept in its own table, which a core without session
/// revocation never reads; recording a mark forgets those older than
/// [`REVOCATION_MARK_RETENTION_MS`] before `now_ms` (this host's clock).
pub async fn revoke_sessions(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
    before_ms: u64,
    now_ms: u64,
) -> Result<u64, RegistryError> {
    storage
        .scope("jazz_account_session_revocation", async |storage| {
            record_revocation(storage, principal, before_ms, now_ms).await
        })
        .await
        .map_err(unavailable)
}

pub(crate) async fn record_revocation(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
    before_ms: u64,
    now_ms: u64,
) -> Result<u64, jazz::db::Error> {
    let forget_before = now_ms.saturating_sub(REVOCATION_MARK_RETENTION_MS);
    async {
        let mut statement = storage.prepare(
            "DELETE FROM _jazz_host_account_session_revocations \
                     WHERE revoked_before_ms < ?1",
            true,
        )?;
        statement.execute([signed(forget_before)?]).await
    }
    .await
    .map_err(storage_error)?;
    // No `RETURNING`: a Durable Object's SQL can't read the rows of
    // a data-modifying statement. The scope reads its own write.
    let before = signed(before_ms).map_err(storage_error)?;
    async {
        let mut statement = storage.prepare(
            "INSERT INTO _jazz_host_account_session_revocations \
                     (issuer, subject, revoked_before_ms) VALUES (?1, ?2, ?3) \
                     ON CONFLICT (issuer, subject) DO UPDATE SET revoked_before_ms = \
                     max(revoked_before_ms, excluded.revoked_before_ms)",
            true,
        )?;
        statement
            .execute([&principal.issuer as &dyn ToSql, &principal.subject, &before])
            .await
    }
    .await
    .map_err(storage_error)?;
    let mark = stored_mark(storage, principal)
        .await
        .map_err(storage_error)?
        .ok_or_else(|| storage_error("the recorded revocation mark is missing"))?;
    unsigned(mark).map_err(storage_error)
}

/// The latest session revocation mark recorded for `principal`.
pub async fn sessions_revoked_before(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
) -> Result<Option<u64>, RegistryError> {
    stored_mark(storage, principal)
        .await
        .map_err(unavailable)?
        .map(unsigned)
        .transpose()
}

/// Whether a session authenticated at `authenticated_at_ms` is refused by
/// its user's revocation `mark` ([`sessions_revoked_before`]): only one
/// authenticated strictly before the mark is.
pub fn session_revoked(mark: Option<u64>, authenticated_at_ms: u64) -> bool {
    mark.is_some_and(|before| before > authenticated_at_ms)
}

async fn stored_mark(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
) -> Result<Option<i64>, SqlError> {
    async {
        let mut statement = storage.prepare(
            "SELECT revoked_before_ms FROM _jazz_host_account_session_revocations \
             WHERE issuer = ?1 AND subject = ?2",
            true,
        )?;
        statement
            .query_row([&principal.issuer, &principal.subject], |row| {
                row.get::<_, i64>(0)
            })
            .await
            .optional()
    }
    .await
}

/// The registry state in the store, inside one read or write.
struct Sql<'a, C>(&'a Storage<C>);

impl<C: SqlConnection> AccountState for Sql<'_, C> {
    type Error = RegistryError;

    async fn assignment(
        &mut self,
        principal: &Principal,
    ) -> Result<Option<Assignment>, RegistryError> {
        async {
            let mut statement = self.0.prepare(
                "SELECT account, active, manage_identities, generation \
                 FROM _jazz_host_account_identities WHERE issuer = ?1 AND subject = ?2",
                true,
            )?;
            statement
                .query_row([&principal.issuer, &principal.subject], |row| {
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, bool>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })
                .await
                .optional()
        }
        .await
        .map_err(unavailable)?
        .map(|(account, active, manage_identities, generation)| {
            Ok(Assignment {
                account: AccountId(uuid(&account)?),
                active,
                manage_identities,
                generation: unsigned(generation)?,
            })
        })
        .transpose()
    }

    async fn account_assigned(&mut self, account: AccountId) -> Result<bool, RegistryError> {
        async {
            let mut statement = self.0.prepare(
                "SELECT EXISTS (SELECT 1 FROM _jazz_host_account_identities WHERE account = ?1)",
                true,
            )?;
            statement
                .query_row([account.0.as_bytes()], |row| row.get(0))
                .await
        }
        .await
        .map_err(unavailable)
    }

    async fn link(&mut self, nonce: Uuid) -> Result<Option<LinkIntent>, RegistryError> {
        async {
            let mut statement = self.0.prepare(
                "SELECT account, approver_issuer, approver_subject, approver_generation, \
                 candidate_issuer, candidate_subject, expires_at, completed \
                 FROM _jazz_host_account_links WHERE nonce = ?1",
                true,
            )?;
            statement
                .query_row([nonce.as_bytes()], |row| {
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        Principal {
                            issuer: row.get(1)?,
                            subject: row.get(2)?,
                        },
                        row.get::<_, i64>(3)?,
                        Principal {
                            issuer: row.get(4)?,
                            subject: row.get(5)?,
                        },
                        row.get::<_, i64>(6)?,
                        row.get::<_, bool>(7)?,
                    ))
                })
                .await
                .optional()
        }
        .await
        .map_err(unavailable)?
        .map(
            |(account, approver, approver_generation, candidate, expires_at, completed)| {
                Ok(LinkIntent {
                    account: AccountId(uuid(&account)?),
                    approver,
                    approver_generation: unsigned(approver_generation)?,
                    candidate,
                    expires_at: unsigned(expires_at)?,
                    completed,
                })
            },
        )
        .transpose()
    }

    async fn put_assignment(
        &mut self,
        principal: &Principal,
        assignment: &Assignment,
    ) -> Result<(), RegistryError> {
        let generation = signed(assignment.generation).map_err(unavailable)?;
        async {
            let mut statement = self.0.prepare(
                "INSERT OR REPLACE INTO _jazz_host_account_identities \
                 (issuer, subject, account, active, manage_identities, generation) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                true,
            )?;
            statement
                .execute([
                    &principal.issuer as &dyn ToSql,
                    &principal.subject,
                    &assignment.account.0.as_bytes().as_slice(),
                    &assignment.active,
                    &assignment.manage_identities,
                    &generation,
                ])
                .await
        }
        .await
        .map(|_| ())
        .map_err(unavailable)?;
        // A device-account founding decides a new app's stage, in this same
        // transaction (a no-op once one is stored).
        if principal.issuer == jazz::tools::identity::DEVICE_ACCOUNT_ISSUER {
            super::device_account_keys::store_new_app_stage(self.0)
                .await
                .map_err(unavailable)?;
        }
        Ok(())
    }

    async fn put_link(&mut self, nonce: Uuid, link: &LinkIntent) -> Result<(), RegistryError> {
        let approver_generation = signed(link.approver_generation).map_err(unavailable)?;
        let expires_at = signed(link.expires_at).map_err(unavailable)?;
        async {
            let mut statement = self.0.prepare(
                "INSERT OR REPLACE INTO _jazz_host_account_links \
                 (nonce, account, approver_issuer, approver_subject, approver_generation, \
                 candidate_issuer, candidate_subject, expires_at, completed) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                true,
            )?;
            statement
                .execute([
                    &nonce.as_bytes().as_slice() as &dyn ToSql,
                    &link.account.0.as_bytes().as_slice(),
                    &link.approver.issuer,
                    &link.approver.subject,
                    &approver_generation,
                    &link.candidate.issuer,
                    &link.candidate.subject,
                    &expires_at,
                    &link.completed,
                ])
                .await
        }
        .await
        .map(|_| ())
        .map_err(unavailable)
    }

    async fn prune_links(&mut self, now: u64) -> Result<(), RegistryError> {
        async {
            let mut statement = self.0.prepare(
                "DELETE FROM _jazz_host_account_links WHERE completed = 0 AND expires_at <= ?1",
                true,
            )?;
            statement.execute([signed(now)?]).await
        }
        .await
        .map(|_| ())
        .map_err(unavailable)
    }
}

fn uuid(bytes: &[u8]) -> Result<Uuid, RegistryError> {
    Uuid::from_slice(bytes).map_err(unavailable)
}

/// Counters and Unix seconds are stored as SQLite's signed integers.
fn unsigned(value: i64) -> Result<u64, RegistryError> {
    u64::try_from(value).map_err(unavailable)
}

fn signed(value: u64) -> Result<i64, SqlError> {
    i64::try_from(value).map_err(|error| SqlError::ToSqlConversionFailure(Box::new(error)))
}

/// A store failure, as the error that undoes a scope.
pub(crate) fn storage_error(error: impl std::fmt::Display) -> jazz::db::Error {
    jazz::db::Error::new(jazz::db::ErrorCode::Storage, error.to_string())
}

pub(crate) fn unavailable(error: impl std::fmt::Display) -> RegistryError {
    RegistryError::Unavailable(error.to_string())
}

// ---------------------------------------------------------------------------
// Routes: `/apps/{id}/admin/accounts/{route}`, all `POST` with a JSON body.
// ---------------------------------------------------------------------------

/// The account routes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountRoute {
    /// `resolve`: [`IdentityRequest`] → [`AccountResponse`].
    Resolve,
    /// `login-or-register`: [`IdentityRequest`] → [`AccountResponse`].
    LoginOrRegister,
    /// `link`: [`LinkRequest`] → [`AccountResponse`] (the account `to` now uses).
    Link,
    /// `found-local-first`: [`FoundDeviceAccountRequest`] → [`AccountResponse`].
    FoundDeviceAccount,
    /// `revoke`: [`RevokeRequest`] → 204.
    Revoke,
    /// `revoke-sessions`: [`RevokeSessionsRequest`] → [`RevokeSessionsResponse`].
    RevokeSessions,
    /// `publish-device-account-key`: [`DeviceAccountKeyPublish`] → [`PublishDeviceAccountKeyResponse`].
    PublishDeviceAccountKey,
    /// `device-account-key`: [`DeviceAccountKeyRequest`] → [`PublishedKey`], or 404.
    DeviceAccountKey,
    /// `device-account-keys`: `{}` → [`device_account_keys::KeyCounts`].
    DeviceAccountKeys,
    /// `device-account-settings`: [`DeviceAccountSettingsRequest`] → [`DeviceAccountSettings`].
    DeviceAccountSettings,
    /// `encryption-settings`: [`EncryptionSettingsRequest`] → [`EncryptionSettingsAnswer`].
    EncryptionSettings,
    /// `encryption-key-counts`: `{}` → [`encryption_settings::EncryptionKeyCounts`].
    EncryptionKeyCounts,
}

/// Who may call a route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteAuthority {
    /// The app's backend, vouching for the identities it names: its admin
    /// secret (`x-jazz-admin-secret`) or, when that header is absent, the
    /// backend secret a backend client holds (`x-jazz-backend-secret`). A
    /// backend client may already act as any user on its sockets, so naming
    /// the user's account here grants it nothing more.
    VouchingBackend,
    /// The admin secret only: linking and revoking.
    Admin,
}

impl AccountRoute {
    /// The route named by the path segment after `admin/accounts/`.
    pub fn from_path(path: &str) -> Option<Self> {
        Some(match path {
            "resolve" => Self::Resolve,
            "login-or-register" => Self::LoginOrRegister,
            "link" => Self::Link,
            "found-local-first" => Self::FoundDeviceAccount,
            "revoke" => Self::Revoke,
            "revoke-sessions" => Self::RevokeSessions,
            "publish-device-account-key" => Self::PublishDeviceAccountKey,
            "device-account-key" => Self::DeviceAccountKey,
            "device-account-keys" => Self::DeviceAccountKeys,
            "device-account-settings" => Self::DeviceAccountSettings,
            "encryption-settings" => Self::EncryptionSettings,
            "encryption-key-counts" => Self::EncryptionKeyCounts,
            _ => return None,
        })
    }

    /// Its path segment after `admin/accounts/`.
    pub fn path(self) -> &'static str {
        match self {
            Self::Resolve => "resolve",
            Self::LoginOrRegister => "login-or-register",
            Self::Link => "link",
            Self::FoundDeviceAccount => "found-local-first",
            Self::Revoke => "revoke",
            Self::RevokeSessions => "revoke-sessions",
            Self::PublishDeviceAccountKey => "publish-device-account-key",
            Self::DeviceAccountKey => "device-account-key",
            Self::DeviceAccountKeys => "device-account-keys",
            Self::DeviceAccountSettings => "device-account-settings",
            Self::EncryptionSettings => "encryption-settings",
            Self::EncryptionKeyCounts => "encryption-key-counts",
        }
    }

    /// The secret a host checks before calling the route.
    pub fn authority(self) -> RouteAuthority {
        match self {
            Self::Resolve
            | Self::LoginOrRegister
            | Self::FoundDeviceAccount
            | Self::PublishDeviceAccountKey
            | Self::DeviceAccountKey
            | Self::DeviceAccountKeys
            | Self::EncryptionKeyCounts => RouteAuthority::VouchingBackend,
            Self::Link
            | Self::Revoke
            | Self::RevokeSessions
            | Self::DeviceAccountSettings
            | Self::EncryptionSettings => RouteAuthority::Admin,
        }
    }
}

/// A refused account request: its status and its body, a `text/plain`
/// code, or `{"error": code}` when `json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteFailure {
    pub status: u16,
    pub body: &'static str,
    pub json: bool,
}

const fn refuse(status: u16, body: &'static str) -> RouteFailure {
    RouteFailure {
        status,
        body,
        json: false,
    }
}

/// A refusal answered as `{"error": body}`: those of device-account keys and
/// the stage.
pub const fn refuse_json(status: u16, body: &'static str) -> RouteFailure {
    RouteFailure {
        status,
        body,
        json: true,
    }
}

/// The stage refused an Ed25519-only proof: 426.
pub const POST_QUANTUM_REFUSAL: RouteFailure = refuse_json(
    426,
    crate::portable::device_account_keys::POST_QUANTUM_REQUIRED,
);

impl RouteFailure {
    /// The body as the host answers it.
    pub fn body_text(&self) -> String {
        if self.json {
            serde_json::json!({ "error": self.body }).to_string()
        } else {
            self.body.to_owned()
        }
    }
}

/// How a registry outcome answers an account request.
pub fn registry_failure(error: RegistryError) -> RouteFailure {
    match error {
        RegistryError::Decision(AccountError::NotAssigned) => refuse(404, "identity_not_assigned"),
        RegistryError::Decision(AccountError::AlreadyAssigned) => {
            refuse(409, "identity_already_assigned")
        }
        RegistryError::Decision(AccountError::NotAuthorized) => {
            refuse(403, "identity_not_authorized")
        }
        RegistryError::Decision(_) => refuse(400, "invalid_link_intent"),
        RegistryError::Unavailable(_) => refuse(503, "account_registry_unavailable"),
    }
}

/// `resolve` and `login-or-register`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityRequest {
    pub identity: Principal,
    /// What signed the proof the backend checked for a device-account
    /// identity: `"ed25519"` or `"jazz.sign.mldsa65-ed25519/1"`. Absent (an
    /// older backend) means Ed25519, so the stage still applies.
    #[serde(default, rename = "proofMechanism")]
    pub proof_mechanism: Option<String>,
}

/// The account an identity uses.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountResponse {
    pub account: Uuid,
    pub identity: Principal,
    pub generation: u64,
}

impl AccountResponse {
    pub fn new(identity: Principal, assignment: Assignment) -> Self {
        Self {
            account: assignment.account.0,
            identity,
            generation: assignment.generation,
        }
    }
}

/// `found-local-first`: the app's backend vouches for a local-first guest:
/// it checked the guest's proof of its key itself (`createJazz` links a
/// guest only on a fresh, single-use challenge the guest signed). The core
/// founds the guest's account deterministically, as `found-local-first`
/// would for the guest's own token.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FoundDeviceAccountRequest {
    pub identity: Principal,
    /// The namespace the guest's account was founded in, when it is not
    /// this app: the endpoint an app-less client's proofs are for.
    #[serde(default)]
    pub audience: Option<String>,
    /// As [`IdentityRequest::proof_mechanism`].
    #[serde(default, rename = "proofMechanism")]
    pub proof_mechanism: Option<String>,
}

/// `link`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkRequest {
    pub from: Principal,
    pub to: Principal,
    /// The link's single-use intent id, when the backend has one (the nonce
    /// of the challenge a guest signed): a second link with the same nonce
    /// is refused, whoever it names.
    #[serde(default)]
    pub nonce: Option<Uuid>,
    /// As [`IdentityRequest::proof_mechanism`], for `from`'s proof.
    #[serde(default, rename = "proofMechanism")]
    pub proof_mechanism: Option<String>,
}

/// `revoke`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeRequest {
    pub approver: Principal,
    pub target: Principal,
}

/// `revoke-sessions`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeSessionsRequest {
    pub identity: Principal,
    /// Unix milliseconds on the backend's clock: sessions its `authenticate`
    /// admitted before this end.
    #[serde(rename = "revokedBefore")]
    pub revoked_before: u64,
}

/// What `revoke-sessions` answers.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeSessionsResponse {
    pub identity: Principal,
    /// The mark now in force: never earlier than one recorded before.
    #[serde(rename = "revokedBefore")]
    pub revoked_before: u64,
}

/// `device-account-key`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceAccountKeyRequest {
    pub subject: String,
}

/// `device-account-keys`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceAccountKeysRequest {}

/// `device-account-settings`: sets what it names; `{}` only reads.
///
/// Its `classicalKeys` is the app's `deviceAccounts.classicalKeys` (row
/// `classical-keys`): which sign-in proofs a device account may use. It is
/// not `encryption-settings`' `classicalKeys` ([`EncryptionSettingsRequest`],
/// `encryption.classicalKeys`), which says how far E2EE device keys may
/// still be classical; the two share their values and raise-only rule but
/// neither reads or moves the other.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceAccountSettingsRequest {
    #[serde(default, rename = "classicalKeys")]
    pub classical_keys: Option<ClassicalKeys>,
    /// Without it, a `classicalKeys` less strict than the stored one is
    /// ignored: the answer names the stage still in force.
    #[serde(default, rename = "allowLowering")]
    pub allow_lowering: bool,
}

/// The core's device-account settings, as `device-account-settings` answers them.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceAccountSettings {
    #[serde(rename = "classicalKeys")]
    pub classical_keys: ClassicalKeys,
}

/// `encryption-settings`: sets what it names; `{}` only reads.
///
/// Its `classicalKeys` is the app's `encryption.classicalKeys` (row
/// `encryption.classical-keys`): how far E2EE device keys may still be
/// classical (E2EE §2.13). It is not `device-account-settings`'
/// `classicalKeys` ([`DeviceAccountSettingsRequest`],
/// `deviceAccounts.classicalKeys`), which says which sign-in proofs a device
/// account may use; the two share their values and raise-only rule but
/// neither reads or moves the other.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptionSettingsRequest {
    #[serde(default, rename = "classicalKeys")]
    pub classical_keys: Option<ClassicalKeys>,
    /// Without it, a `classicalKeys` less strict than the stored one is
    /// ignored: the answer names the stage still in force.
    #[serde(default, rename = "allowLowering")]
    pub allow_lowering: bool,
}

/// What `encryption-settings` answers: the stage, not its cuts (which only
/// clients are told).
pub type EncryptionSettingsAnswer = DeviceAccountSettings;

/// `encryption-key-counts`: the environment label the app's clients open it
/// in, which their key rows' signatures bind (`""` for none).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EncryptionKeyCountsRequest {
    pub environment: String,
}

/// What the encryption routes need of the core that serves the store:
/// its accepted position, its device rows, and its clients.
pub trait EncryptionCore {
    /// The core's accepted position now: the cut a stricter stage records.
    fn accepted_through(&self) -> Result<u64, RegistryError>;
    /// The device counts of [`encryption_settings::EncryptionKeyCounts`],
    /// verified under `environment` and `settings`
    /// ([`super::encryption_key_counts::device_key_counts`]).
    fn device_key_counts(
        &self,
        environment: &str,
        settings: &encryption_settings::EncryptionSettings,
    ) -> Result<super::encryption_key_counts::DeviceKeyCounts, RegistryError>;
    /// Serve the core's clients under `settings` from now on: tell them
    /// its stage, and refuse older clients as it says
    /// ([`encryption_settings::EncryptionSettings::refuses_older_clients`]).
    fn tell(&self, settings: encryption_settings::EncryptionSettings);
}

/// A host whose store has no core: nothing to tell, nothing to count, and
/// no position to record, so it cannot set a stage.
pub struct WithoutCore;

impl EncryptionCore for WithoutCore {
    fn accepted_through(&self) -> Result<u64, RegistryError> {
        Err(unavailable("encryption settings need the app's core"))
    }
    fn device_key_counts(
        &self,
        _: &str,
        _: &encryption_settings::EncryptionSettings,
    ) -> Result<super::encryption_key_counts::DeviceKeyCounts, RegistryError> {
        Err(unavailable("encryption key counts need the app's core"))
    }
    fn tell(&self, _: encryption_settings::EncryptionSettings) {}
}

/// `encryption-settings`: store what the request sets (with `core`'s
/// position as a stricter stage's cut; a lower stage only with
/// `allowLowering`) and tell `core`'s clients, then answer the setting in
/// force.
pub async fn encryption_settings_route(
    storage: &Storage<impl SqlConnection + Send>,
    request: EncryptionSettingsRequest,
    core: &dyn EncryptionCore,
) -> Result<EncryptionSettingsAnswer, RouteFailure> {
    let settings = match request.classical_keys {
        Some(next) => {
            let now = core.accepted_through().map_err(registry_failure)?;
            let settings = storage
                .scope("jazz_encryption_settings", async |storage| {
                    encryption_settings::store(storage, next, now, request.allow_lowering).await
                })
                .await
                .map_err(|error| registry_failure(unavailable(error)))?;
            core.tell(settings.clone());
            settings
        }
        None => encryption_settings::encryption_settings(storage)
            .await
            .map_err(registry_failure)?,
    };
    Ok(EncryptionSettingsAnswer {
        classical_keys: settings.classical_keys,
    })
}

/// `encryption-key-counts`: `core`'s device counts, verified under the
/// request's environment, and the setting.
pub async fn encryption_key_counts_route(
    storage: &Storage<impl SqlConnection + Send>,
    request: EncryptionKeyCountsRequest,
    core: &dyn EncryptionCore,
) -> Result<encryption_settings::EncryptionKeyCounts, RouteFailure> {
    let settings = encryption_settings::encryption_settings(storage)
        .await
        .map_err(registry_failure)?;
    let counts = core
        .device_key_counts(&request.environment, &settings)
        .map_err(registry_failure)?;
    Ok(encryption_settings::EncryptionKeyCounts::new(
        counts,
        settings.classical_keys,
    ))
}

/// What `publish-device-account-key` answers.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishDeviceAccountKeyResponse {
    /// The identity's account, or `null` until a sign-in founds one.
    pub account: Option<Uuid>,
    pub published: bool,
}

/// The mechanism a forwarded proof names: absent is Ed25519.
pub fn proof_mechanism(named: Option<&str>) -> Result<SignInMechanism, RouteFailure> {
    match named {
        None => Ok(SignInMechanism::Ed25519),
        Some(named) => {
            SignInMechanism::parse(named).ok_or(refuse_json(400, "unsupported_proof_mechanism"))
        }
    }
}

pub fn publish_answer(
    outcome: Result<PublishOutcome, RegistryError>,
) -> Result<PublishDeviceAccountKeyResponse, RouteFailure> {
    match outcome.map_err(registry_failure)? {
        PublishOutcome::Published(account) => Ok(PublishDeviceAccountKeyResponse {
            account: account.map(|account| account.0),
            published: true,
        }),
        PublishOutcome::Conflict => Err(refuse_json(409, "device_account_key_conflict")),
        PublishOutcome::Refused => Err(POST_QUANTUM_REFUSAL),
    }
}

/// 400 on a bad proof.
pub fn verify_publish(
    publish: &DeviceAccountKeyPublish,
    app_id: Uuid,
    now_seconds: u64,
) -> Result<VerifiedDeviceAccountKeyPublish, RouteFailure> {
    jazz::tools::identity::verify_device_account_key_publish_at(publish, app_id, now_seconds)
        .map_err(|_| refuse_json(400, "invalid_device_account_key_publish"))
}

/// `publish-device-account-key`: the core verifies the publish itself.
pub async fn publish_device_account_key_route(
    storage: &Storage<impl SqlConnection + Send>,
    publish: DeviceAccountKeyPublish,
    app_id: Uuid,
    now_seconds: u64,
) -> Result<PublishDeviceAccountKeyResponse, RouteFailure> {
    let verified = verify_publish(&publish, app_id, now_seconds)?;
    publish_answer(device_account_keys::publish(storage, &verified).await)
}

/// `device-account-settings`: store what the request sets, then answer the
/// settings in force.
pub async fn device_account_settings_route(
    storage: &Storage<impl SqlConnection + Send>,
    request: DeviceAccountSettingsRequest,
) -> Result<DeviceAccountSettings, RouteFailure> {
    if let Some(stage) = request.classical_keys {
        device_account_keys::set_classical_keys(storage, stage, request.allow_lowering)
            .await
            .map_err(registry_failure)?;
    }
    Ok(DeviceAccountSettings {
        classical_keys: device_account_keys::classical_keys(storage)
            .await
            .map_err(registry_failure)?,
    })
}

pub async fn device_account_key_route(
    storage: &Storage<impl SqlConnection + Send>,
    request: DeviceAccountKeyRequest,
) -> Result<PublishedKey, RouteFailure> {
    device_account_keys::published_key(storage, &request.subject)
        .await
        .map_err(registry_failure)?
        .ok_or(refuse_json(404, "device_account_key_not_found"))
}

/// How long a backend-vouched link stays open between its request and its
/// accept (both made by one `link` call).
pub const LINK_TTL_SECONDS: u64 = 300;

/// `login-or-register` and `link` (`to`) name an external identity: the
/// backend's own auth verified it, so it must be one a session can be.
pub fn require_external_identity(identity: &Principal) -> Result<(), RouteFailure> {
    identity
        .validate(false)
        .map_err(|_| refuse(400, "invalid_external_identity"))
}

/// `found-local-first` founds only local-first guests.
pub fn require_device_account_identity(identity: &Principal) -> Result<(), RouteFailure> {
    if identity.issuer != jazz::tools::identity::DEVICE_ACCOUNT_ISSUER {
        return Err(refuse(400, "local_first_identity_required"));
    }
    Ok(())
}

/// The namespace a local-first founder's account id derives from: the
/// audience its proof was verified against, an app id or any other name.
pub fn device_account_founding_app(audience: &str) -> jazz::tools::AppId {
    jazz::tools::AppId::from_string(audience)
        .unwrap_or_else(|_| jazz::tools::AppId::from_name(audience))
}

/// The founding namespace `found-local-first` names: its `audience`, or
/// this app (`app_id`) without one.
pub fn founding_app(audience: Option<&str>, app_id: Uuid) -> Result<Uuid, RouteFailure> {
    match audience.map(str::trim) {
        Some("") => Err(refuse(400, "invalid_local_first_audience")),
        Some(audience) => Ok(*device_account_founding_app(audience).uuid()),
        None => Ok(app_id),
    }
}

/// The request-and-accept steps of `link`, the same the two users' own
/// credentials would take, once `from`'s account was found: a host runs
/// `request` and then `accept`, and answers with the account `accept`
/// assigned.
pub struct LinkSteps {
    pub request: AccountCommand,
    pub accept: AccountCommand,
}

/// [`LinkSteps`] for `request` at `now_seconds`, with `fresh_nonce` when the
/// request names none.
pub fn link_steps(
    request: &LinkRequest,
    now_seconds: u64,
    fresh_nonce: impl FnOnce() -> Uuid,
) -> Result<LinkSteps, RouteFailure> {
    let expires_at = now_seconds
        .checked_add(LINK_TTL_SECONDS)
        .ok_or(refuse(503, "invalid_clock"))?;
    let nonce = request.nonce.unwrap_or_else(fresh_nonce);
    Ok(LinkSteps {
        request: AccountCommand::RequestLink {
            approver: request.from.clone(),
            candidate: request.to.clone(),
            nonce,
            now: now_seconds,
            expires_at,
        },
        accept: AccountCommand::AcceptLink {
            candidate: request.to.clone(),
            nonce,
            now: now_seconds,
        },
    })
}

/// The assignment a register, found, link or accept command answers with.
pub fn assignment_of(result: AccountCommandResult) -> Assignment {
    let AccountCommandResult::Assignment(assignment) = result else {
        unreachable!("an assigning command returns an assignment")
    };
    assignment
}

/// Only the authenticated backend's resolve route may request impersonation.
/// Check the indexed account assignment without granting login or management
/// rights to this synthetic identity. Revocations apply to individual logins.
pub(crate) async fn resolve_for_backend(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
) -> Result<Assignment, RegistryError> {
    if principal.issuer != account_registry::IMPERSONATION_ISSUER {
        return login(storage, principal).await;
    }
    let id = Uuid::parse_str(&principal.subject).map_err(|_| AccountError::NotAssigned)?;
    let account = AccountId(id);
    if id.is_nil()
        || id.to_string() != principal.subject
        || !Sql(storage).account_assigned(account).await?
    {
        return Err(AccountError::NotAssigned.into());
    }
    Ok(Assignment {
        account,
        active: true,
        manage_identities: false,
        generation: 0,
    })
}

/// `resolve`: read-only administrative lookup; service authority can resolve
/// an assignment but cannot create or link one.
pub async fn resolve(
    storage: &Storage<impl SqlConnection + Send>,
    request: IdentityRequest,
) -> Result<AccountResponse, RouteFailure> {
    let assignment = resolve_for_backend(storage, &request.identity)
        .await
        .map_err(registry_failure)?;
    Ok(AccountResponse::new(request.identity, assignment))
}

/// `login-or-register`: the app's backend vouches for this identity
/// (`createJazz` in front of a remote core): its own auth verified the user,
/// so the core resolves the assignment or creates the account (as
/// `new_account`), as `login-or-register` would for the user's own
/// credential. Also answers whether the account was created, for a host
/// that tells its live sessions.
pub async fn login_or_register_route(
    storage: &Storage<impl SqlConnection + Send>,
    request: IdentityRequest,
    new_account: impl FnOnce() -> AccountId,
) -> Result<(AccountResponse, bool), RouteFailure> {
    require_external_identity(&request.identity)?;
    let result = login_or_register(storage, &request.identity, new_account)
        .await
        .map_err(registry_failure)?;
    Ok((
        AccountResponse::new(request.identity, result.assignment),
        result.created,
    ))
}

/// `found-local-first`, in the app `app_id` unless the request names
/// another audience.
pub async fn found_device_account(
    storage: &Storage<impl SqlConnection + Send>,
    request: FoundDeviceAccountRequest,
    app_id: Uuid,
) -> Result<AccountResponse, RouteFailure> {
    require_device_account_identity(&request.identity)?;
    let app = founding_app(request.audience.as_deref(), app_id)?;
    let result = execute(
        storage,
        &AccountCommand::FoundDeviceAccount {
            principal: request.identity.clone(),
            app,
        },
    )
    .await
    .map_err(registry_failure)?;
    Ok(AccountResponse::new(
        request.identity,
        assignment_of(result),
    ))
}

/// `link`: the app's backend vouches for both identities: link `to` to the
/// account `from` uses. `from` must already have one (a user the backend
/// signed in, or a local-first guest founded from its own key proof):
/// linking never creates it.
pub async fn link(
    storage: &Storage<impl SqlConnection + Send>,
    request: LinkRequest,
    now_seconds: u64,
    fresh_nonce: impl FnOnce() -> Uuid,
) -> Result<AccountResponse, RouteFailure> {
    require_external_identity(&request.to)?;
    login(storage, &request.from)
        .await
        .map_err(registry_failure)?;
    let steps = link_steps(&request, now_seconds, fresh_nonce)?;
    execute(storage, &steps.request)
        .await
        .map_err(registry_failure)?;
    let accepted = execute(storage, &steps.accept)
        .await
        .map_err(registry_failure)?;
    Ok(AccountResponse::new(request.to, assignment_of(accepted)))
}

/// `revoke`: the app's backend vouches for `approver`, an identity of the
/// account, and revokes `target`, another of its identities, as the
/// approver's own credential would. The assignment stays: the target can no
/// longer sign in, and is never reassigned.
pub async fn revoke(
    storage: &Storage<impl SqlConnection + Send>,
    request: RevokeRequest,
) -> Result<(), RouteFailure> {
    execute(
        storage,
        &AccountCommand::Revoke {
            approver: request.approver,
            target: request.target,
        },
    )
    .await
    .map(|_| ())
    .map_err(registry_failure)
}

/// `revoke-sessions` (`jazz.revokeUser`): end the identity's sessions
/// authenticated before `revokedBefore`. The host closes the user's live
/// sessions with the mark this answers, and refuses those stated later with
/// an older `authenticatedAt` ([`session_revoked`]). The assignment is
/// untouched: the user signs in again as before.
pub async fn revoke_sessions_route(
    storage: &Storage<impl SqlConnection + Send>,
    request: RevokeSessionsRequest,
    now_ms: u64,
) -> Result<RevokeSessionsResponse, RouteFailure> {
    let revoked_before =
        revoke_sessions(storage, &request.identity, request.revoked_before, now_ms)
            .await
            .map_err(registry_failure)?;
    Ok(RevokeSessionsResponse {
        identity: request.identity,
        revoked_before,
    })
}

/// Treat an unreadable encryption status as encrypting so account checks
/// still require a registry and refuse foreign founding where applicable.
pub fn encrypts_or_unknown<E>(status: Result<bool, E>) -> bool {
    status.unwrap_or(true)
}

/// The rule that an encrypting app serves only device accounts founded
/// in its own namespace (E2EE protocol R5, R6): the registry keeps no record
/// of which namespace founded an account, so an account founded for another
/// audience could not be told from the app's own, and no account record is
/// accepted for it. Founding one in `founding` (the namespace the founding
/// names; `own` is the app's) is refused at the first point a host sees it,
/// and the registry view refuses its records (`founded_for_another_audience`)
/// for any that exist already. `encrypts` says whether the app has Jazz's
/// system tables, asked only for a foreign namespace; a host that cannot tell
/// answers true.
pub fn refuse_foreign_founding(
    own: Uuid,
    founding: Uuid,
    encrypts: impl FnOnce() -> bool,
) -> Result<(), &'static str> {
    if founding == own || !encrypts() {
        return Ok(());
    }
    Err("an app that encrypts columns serves device accounts founded for its own app id only")
}

/// What a host needs besides the store to [`serve`] an account route.
pub struct RouteContext<'a> {
    /// The app the core serves: where a local-first guest is founded when
    /// the request names no other audience.
    pub app_id: Uuid,
    /// This host's clock, Unix milliseconds.
    pub now_ms: u64,
    /// A fresh random id: a new account, or a link nonce the request doesn't
    /// name.
    pub fresh_id: &'a mut dyn FnMut() -> Uuid,
    /// Whether the app has Jazz's system tables ([`refuse_foreign_founding`]):
    /// true when the host cannot tell.
    pub encrypts: &'a dyn Fn() -> bool,
}

/// An account route's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteReply {
    pub status: u16,
    pub body: RouteBody,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteBody {
    /// No body (204).
    Empty,
    /// `application/json`.
    Json(String),
    /// `text/plain; charset=utf-8`: a refusal.
    Text(String),
}

/// What the account route also changed, for a host that tells its live
/// sessions (native's owner announces both).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RouteEffects {
    /// An assignment may have changed: live sessions re-check theirs.
    pub assignments_changed: bool,
    /// Sessions of this identity authenticated before the mark are revoked.
    pub sessions_revoked: Option<(Principal, u64)>,
}

/// Serve `route` with its JSON `body`, after the host checked the secret
/// [`AccountRoute::authority`] names: the status and body to answer, as the
/// native server answers them, and what changed. A body that is not JSON is
/// refused with 400, one that is not the route's request with 422 (as
/// native's request extraction does; the message text is this module's).
pub async fn serve(
    storage: &Storage<impl SqlConnection + Send>,
    route: AccountRoute,
    body: &[u8],
    context: RouteContext<'_>,
) -> (RouteReply, RouteEffects) {
    serve_with_core(storage, route, body, context, &WithoutCore).await
}

/// [`serve`] for a host whose store `core` serves: the encryption routes
/// read and tell it.
pub async fn serve_with_core(
    storage: &Storage<impl SqlConnection + Send>,
    route: AccountRoute,
    body: &[u8],
    context: RouteContext<'_>,
    core: &dyn EncryptionCore,
) -> (RouteReply, RouteEffects) {
    let mut effects = RouteEffects::default();
    let reply = async {
        Ok(match route {
            AccountRoute::Resolve => {
                let request: IdentityRequest = parse(body)?;
                staged(storage, &request.identity, &request.proof_mechanism).await?;
                json(resolve(storage, request).await)
            }
            AccountRoute::LoginOrRegister => {
                let request: IdentityRequest = parse(body)?;
                staged(storage, &request.identity, &request.proof_mechanism).await?;
                let result =
                    login_or_register_route(storage, request, || AccountId((context.fresh_id)()))
                        .await;
                effects.assignments_changed = match &result {
                    Ok((_, created)) => *created,
                    Err(failure) => failure.status == 503,
                };
                json(result.map(|(response, _)| response))
            }
            AccountRoute::Link => {
                let request: LinkRequest = parse(body)?;
                staged(storage, &request.from, &request.proof_mechanism).await?;
                let result = link(storage, request, context.now_ms / 1000, || {
                    (context.fresh_id)()
                })
                .await;
                effects.assignments_changed = changed(&result);
                json(result)
            }
            AccountRoute::FoundDeviceAccount => {
                let request: FoundDeviceAccountRequest = parse(body)?;
                staged(storage, &request.identity, &request.proof_mechanism).await?;
                let result = match founding_app(request.audience.as_deref(), context.app_id)
                    .and_then(|app| {
                        refuse_foreign_founding(context.app_id, app, context.encrypts)
                            .map_err(|body| refuse(400, body))
                    }) {
                    Ok(()) => found_device_account(storage, request, context.app_id).await,
                    Err(failure) => Err(failure),
                };
                effects.assignments_changed = changed(&result);
                json(result)
            }
            AccountRoute::Revoke => {
                let result = revoke(storage, parse(body)?).await;
                effects.assignments_changed = changed(&result);
                match result {
                    Ok(()) => RouteReply {
                        status: 204,
                        body: RouteBody::Empty,
                    },
                    Err(failure) => failed(failure),
                }
            }
            AccountRoute::RevokeSessions => {
                let request: RevokeSessionsRequest = parse(body)?;
                let (identity, before) = (request.identity.clone(), request.revoked_before);
                let result = revoke_sessions_route(storage, request, context.now_ms).await;
                // A failed write may still have committed: end the sessions
                // on the mark asked for.
                effects.sessions_revoked = Some(match &result {
                    Ok(response) => (identity, response.revoked_before),
                    Err(_) => (identity, before),
                });
                json(result)
            }
            AccountRoute::PublishDeviceAccountKey => {
                let result = publish_device_account_key_route(
                    storage,
                    parse(body)?,
                    context.app_id,
                    context.now_ms / 1000,
                )
                .await;
                json(result)
            }
            AccountRoute::DeviceAccountKey => {
                json(device_account_key_route(storage, parse(body)?).await)
            }
            AccountRoute::DeviceAccountKeys => {
                let DeviceAccountKeysRequest {} = parse(body)?;
                json(
                    device_account_keys::counts(storage)
                        .await
                        .map_err(registry_failure),
                )
            }
            AccountRoute::DeviceAccountSettings => {
                json(device_account_settings_route(storage, parse(body)?).await)
            }
            AccountRoute::EncryptionSettings => {
                json(encryption_settings_route(storage, parse(body)?, core).await)
            }
            AccountRoute::EncryptionKeyCounts => {
                json(encryption_key_counts_route(storage, parse(body)?, core).await)
            }
        })
    }
    .await
    .unwrap_or_else(|refused: RouteReply| refused);
    (reply, effects)
}

/// Whether a command route's outcome may have changed an assignment: a
/// success, or a store failure (which may come after the write committed).
/// A refusal changes nothing.
fn changed<T>(result: &Result<T, RouteFailure>) -> bool {
    match result {
        Ok(_) => true,
        Err(failure) => failure.status == 503,
    }
}

fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, RouteReply> {
    serde_json::from_slice(body).map_err(|error| {
        let (status, what) = match error.classify() {
            serde_json::error::Category::Data => (
                422,
                "Failed to deserialize the JSON body into the target type",
            ),
            _ => (400, "Failed to parse the request body as JSON"),
        };
        RouteReply {
            status,
            body: RouteBody::Text(format!("{what}: {error}")),
        }
    })
}

fn json<T: Serialize>(result: Result<T, RouteFailure>) -> RouteReply {
    match result {
        Ok(value) => match serde_json::to_string(&value) {
            Ok(body) => RouteReply {
                status: 200,
                body: RouteBody::Json(body),
            },
            Err(_) => failed(refuse(500, "response_not_serializable")),
        },
        Err(failure) => failed(failure),
    }
}

fn failed(failure: RouteFailure) -> RouteReply {
    RouteReply {
        status: failure.status,
        body: if failure.json {
            RouteBody::Json(failure.body_text())
        } else {
            RouteBody::Text(failure.body.to_owned())
        },
    }
}

/// The stage, applied to a forwarded proof of `principal`
/// ([`device_account_keys::admits`]).
async fn staged(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
    named: &Option<String>,
) -> Result<(), RouteReply> {
    let mechanism = proof_mechanism(named.as_deref()).map_err(failed)?;
    match device_account_keys::stage_admits(storage, principal, mechanism).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(failed(POST_QUANTUM_REFUSAL)),
        Err(error) => Err(failed(registry_failure(error))),
    }
}

/// The registry as core's checks beside the account tables' policies read
/// it (E2EE protocol R5, R6). Core reads it on the store's own connection,
/// inside the write's transaction: a second connection to a shared
/// in-memory database, which has no write-ahead log, is locked out while
/// the store's connection holds a write, and a Durable Object has one
/// connection only. Every host installs this one view.
pub struct RegistryFounders {
    app: Uuid,
}

/// The identities of `account` in the registry's tables on `conn`, or none
/// for a store whose registry never opened.
async fn identities_of(
    conn: &Storage<impl SqlConnection + Send>,
    account: AccountId,
) -> Result<Vec<(String, String)>, jazz::db::Error> {
    let mut statement = conn
        .prepare(
            "SELECT issuer, subject FROM _jazz_host_account_identities WHERE account = ?1",
            true,
        )
        .map_err(storage_error)?;
    statement
        .query_map([account.0.as_bytes()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .await
        .map_err(storage_error)?
        .collect::<Vec<_>>()
        .await
        .map_err(storage_error)
}

impl RegistryFounders {
    pub fn new(app: Uuid) -> Self {
        Self { app }
    }

    /// An account was founded by a device-account identity when one of its
    /// device-account identities derives its id: linking a device-account
    /// identity into another account keeps that account's id.
    fn founded(
        &self,
        account: AccountId,
        identities: Result<Vec<(String, String)>, jazz::db::Error>,
    ) -> Result<Option<bool>, String> {
        // A registry that cannot be read, a missing table included, is an
        // error that refuses the write: never "an account nobody founded",
        // which would let the session's issuer decide.
        let identities =
            identities.map_err(|error| format!("the account registry cannot be read: {error}"))?;
        if identities.is_empty() {
            return Ok(None);
        }
        Ok(Some(identities.iter().any(|(issuer, subject)| {
            issuer == jazz::identity::DEVICE_ACCOUNT_ISSUER
                && jazz::account_registry::device_account_id(self.app, subject) == account
        })))
    }
}

impl<C: jazz::storage::SqlConnection + Send> jazz::db::AccountRegistryView<C> for RegistryFounders {
    fn founded_by_device_account<'a>(
        &'a self,
        store: &'a Storage<C>,
        account: AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<Option<bool>, String>> {
        Box::pin(async move { self.founded(account, identities_of(store, account).await) })
    }

    /// An account whose identities are all device-account identities and
    /// none of which derives its id in this app's namespace was founded for
    /// another audience (`found-local-first` and a guest's first admission
    /// may name one). An encrypting app does not serve such accounts: this rule is
    /// the documented one (E2EE protocol R5, R6), and the founding routes
    /// refuse to create them. An account with an external identity is not
    /// told apart from one the app founded, so it reads as the app's.
    fn founded_for_another_audience<'a>(
        &'a self,
        store: &'a Storage<C>,
        account: AccountId,
    ) -> futures::future::LocalBoxFuture<'a, Result<bool, String>> {
        Box::pin(async move {
            let identities = identities_of(store, account)
                .await
                .map_err(|error| format!("the account registry cannot be read: {error}"))?;
            if identities.is_empty() {
                return Ok(false);
            }
            let founded = identities.iter().any(|(issuer, subject)| {
                issuer == jazz::identity::DEVICE_ACCOUNT_ISSUER
                    && jazz::account_registry::device_account_id(self.app, subject) == account
            });
            if founded {
                return Ok(false);
            }
            Ok(!identities
                .iter()
                .any(|(issuer, _)| issuer != jazz::identity::DEVICE_ACCOUNT_ISSUER))
        })
    }
}

#[cfg(test)]
mod tests {
    //! The registry over the store any host gives it: the native SQLite
    //! owner, and the emulated Durable Object SQL (callback scopes only, no
    //! `RETURNING`), so a Durable Object host serves what the native server
    //! serves.

    use super::*;

    /// A host that cannot read its encryption status refuses Mallory's
    /// foreign founding. Inject the error here to exercise the shared policy.
    #[test]
    fn unreadable_encryption_status_refuses_foreign_founding() {
        let own = Uuid::from_u128(1);
        let foreign = Uuid::from_u128(2);

        assert!(refuse_foreign_founding(own, foreign, || encrypts_or_unknown(Err(()))).is_err());
        assert!(
            refuse_foreign_founding(own, foreign, || encrypts_or_unknown(Ok::<_, ()>(false)))
                .is_ok()
        );
    }

    fn principal(subject: &str) -> Principal {
        Principal {
            issuer: "jazz:app:test".into(),
            subject: subject.into(),
        }
    }

    /// Each test runs on both store owners, its registry freshly opened.
    fn open_registry<C: SqlConnection + Send>(storage: Storage<C>) -> Storage<C> {
        jazz::db::block_on(open(&storage)).unwrap();
        // Opening again finds the tables and keeps them.
        jazz::db::block_on(open(&storage)).unwrap();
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

    fn ids() -> impl FnMut() -> Uuid {
        let mut next = 0u128;
        move || {
            next += 1;
            Uuid::from_u128(next)
        }
    }

    fn post(
        storage: &Storage<impl SqlConnection + Send>,
        route: &str,
        body: serde_json::Value,
        fresh_id: &mut dyn FnMut() -> Uuid,
        now_ms: u64,
    ) -> (RouteReply, RouteEffects) {
        jazz::db::block_on(serve(
            storage,
            AccountRoute::from_path(route).unwrap(),
            body.to_string().as_bytes(),
            RouteContext {
                app_id: Uuid::from_u128(0xa11),
                now_ms,
                fresh_id,
                encrypts: &|| false,
            },
        ))
    }

    fn post_raw(
        storage: &Storage<impl SqlConnection + Send>,
        body: &[u8],
        fresh_id: &mut dyn FnMut() -> Uuid,
    ) -> (RouteReply, RouteEffects) {
        let context = RouteContext {
            app_id: Uuid::nil(),
            now_ms: 0,
            fresh_id,
            encrypts: &|| false,
        };
        jazz::db::block_on(serve(storage, AccountRoute::Resolve, body, context))
    }

    fn account_of(reply: &RouteReply) -> Uuid {
        let RouteBody::Json(body) = &reply.body else {
            panic!("expected a JSON body: {reply:?}")
        };
        serde_json::from_str::<AccountResponse>(body)
            .unwrap()
            .account
    }

    fn text(status: u16, body: &str) -> RouteReply {
        RouteReply {
            status,
            body: RouteBody::Text(body.into()),
        }
    }

    /// alice's first `login-or-register` creates her account and answers it
    /// as native does; a repeat (a backend that lost the response) and a
    /// `resolve` find the same account and create nothing. bob, never
    /// registered, resolves to 404.
    ///
    /// ```
    /// backend ──login-or-register(alice)──► registry: created  (account A)
    /// backend ──login-or-register(alice)──► registry: found    (account A)
    /// backend ──resolve(alice)────────────► A      resolve(bob) ──► 404
    /// ```
    #[test]
    fn register_then_login_finds_the_same_account() {
        fn check(store: &str, storage: Storage<impl SqlConnection + Send>) {
            let mut fresh_id = ids();
            let alice = serde_json::json!({ "identity": principal("alice") });
            let (created, effects) = post(
                &storage,
                "login-or-register",
                alice.clone(),
                &mut fresh_id,
                0,
            );
            assert_eq!(
                created.body,
                RouteBody::Json(format!(
                    r#"{{"account":"{}","identity":{{"issuer":"jazz:app:test","subject":"alice"}},"generation":0}}"#,
                    Uuid::from_u128(1)
                )),
                "{store}"
            );
            assert_eq!(created.status, 200, "{store}");
            assert!(
                effects.assignments_changed,
                "{store}: a creation is announced"
            );

            let (again, effects) = post(
                &storage,
                "login-or-register",
                alice.clone(),
                &mut fresh_id,
                0,
            );
            assert_eq!(again, created, "{store}");
            assert!(
                !effects.assignments_changed,
                "{store}: a found login changes nothing"
            );
            let (resolved, _) = post(&storage, "resolve", alice, &mut fresh_id, 0);
            assert_eq!(resolved, created, "{store}");
            assert_eq!(
                jazz::db::block_on(login(&storage, &principal("alice")))
                    .unwrap()
                    .account,
                AccountId(Uuid::from_u128(1)),
                "{store}"
            );

            let (bob, _) = post(
                &storage,
                "resolve",
                serde_json::json!({ "identity": principal("bob") }),
                &mut fresh_id,
                0,
            );
            assert_eq!(bob, text(404, "identity_not_assigned"), "{store}");
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// Alice's backend can resolve her account for impersonation. Exercise
    /// the registry routes directly because a client cannot attempt to register
    /// the reserved issuer or inspect whether the lookup created a login.
    #[test]
    fn impersonation_resolves_an_account_without_creating_a_login() {
        fn check(storage: Storage<impl SqlConnection + Send>) {
            let mut fresh = ids();
            let acting = Principal {
                issuer: account_registry::IMPERSONATION_ISSUER.into(),
                subject: Uuid::from_u128(1).to_string(),
            };
            let mut ask = |route: &str, who: &Principal| {
                post(
                    &storage,
                    route,
                    serde_json::json!({"identity": who}),
                    &mut fresh,
                    0,
                )
            };
            assert_eq!(
                ask("resolve", &acting).0,
                text(404, "identity_not_assigned")
            );
            let alice = ask("login-or-register", &principal("alice")).0;
            let (resolved, effects) = ask("resolve", &acting);
            assert_eq!(account_of(&resolved), account_of(&alice));
            assert!(!effects.assignments_changed);
            assert_eq!(ask("login-or-register", &acting).0.status, 400);
            assert!(matches!(
                jazz::db::block_on(login(&storage, &acting)),
                Err(RegistryError::Decision(AccountError::NotAssigned))
            ));
        }
        check(open_registry(Storage::open_in_memory().unwrap()));
        check(open_registry(
            Storage::managed_emulation_in_memory().unwrap(),
        ));
    }

    /// The backend links bob to alice's account with a nonce: bob resolves
    /// to it. The same nonce again, for mallory, is refused and links
    /// nothing; linking from carol, who has no account, never creates one;
    /// linking alice to bob, who already has an account, is a conflict.
    ///
    /// ```
    /// alice(A) ──link(nonce n)──► bob ⇒ A
    /// alice(A) ──link(nonce n)──► mallory ✗ 400   carol ──link──► dave ✗ 404
    /// ```
    #[test]
    fn a_link_shares_one_account_and_its_nonce_is_single_use() {
        fn check(store: &str, storage: Storage<impl SqlConnection + Send>) {
            let mut fresh_id = ids();
            let (alice, _) = post(
                &storage,
                "login-or-register",
                serde_json::json!({ "identity": principal("alice") }),
                &mut fresh_id,
                0,
            );
            let nonce = Uuid::from_u128(0x7e57);
            let link_to = |to: &str| serde_json::json!({ "from": principal("alice"), "to": principal(to), "nonce": nonce });
            let (linked, effects) = post(&storage, "link", link_to("bob"), &mut fresh_id, 1_000);
            assert_eq!(linked.status, 200, "{store}: {linked:?}");
            assert_eq!(account_of(&linked), account_of(&alice), "{store}");
            assert!(effects.assignments_changed, "{store}");

            let (replayed, effects) =
                post(&storage, "link", link_to("mallory"), &mut fresh_id, 2_000);
            assert_eq!(replayed, text(400, "invalid_link_intent"), "{store}");
            assert!(
                !effects.assignments_changed,
                "{store}: a refusal changes nothing"
            );
            assert!(
                matches!(
                    jazz::db::block_on(login(&storage, &principal("mallory"))),
                    Err(RegistryError::Decision(AccountError::NotAssigned))
                ),
                "{store}"
            );

            let (nobody, _) = post(
                &storage,
                "link",
                serde_json::json!({ "from": principal("carol"), "to": principal("dave") }),
                &mut fresh_id,
                2_000,
            );
            assert_eq!(nobody, text(404, "identity_not_assigned"), "{store}");
            let (merge, _) = post(
                &storage,
                "link",
                serde_json::json!({ "from": principal("alice"), "to": principal("bob") }),
                &mut fresh_id,
                2_000,
            );
            assert_eq!(merge, text(409, "identity_already_assigned"), "{store}");
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// alice revokes bob, another identity of her account: bob no longer
    /// signs in (403), login-or-register can't revive him, and alice still
    /// signs in. A local-first guest is founded deterministically, in this
    /// app or the audience named.
    #[test]
    fn revoking_an_identity_is_permanent_and_founding_is_deterministic() {
        fn check(store: &str, storage: Storage<impl SqlConnection + Send>) {
            let mut fresh_id = ids();
            post(
                &storage,
                "login-or-register",
                serde_json::json!({ "identity": principal("alice") }),
                &mut fresh_id,
                0,
            );
            post(
                &storage,
                "link",
                serde_json::json!({ "from": principal("alice"), "to": principal("bob") }),
                &mut fresh_id,
                0,
            );
            let (revoked, effects) = post(
                &storage,
                "revoke",
                serde_json::json!({ "approver": principal("alice"), "target": principal("bob") }),
                &mut fresh_id,
                0,
            );
            assert_eq!(
                revoked,
                RouteReply {
                    status: 204,
                    body: RouteBody::Empty
                },
                "{store}"
            );
            assert!(effects.assignments_changed, "{store}");
            for route in ["resolve", "login-or-register"] {
                let (bob, _) = post(
                    &storage,
                    route,
                    serde_json::json!({ "identity": principal("bob") }),
                    &mut fresh_id,
                    0,
                );
                assert_eq!(
                    bob,
                    text(403, "identity_not_authorized"),
                    "{store}: {route}"
                );
            }
            assert!(
                jazz::db::block_on(login(&storage, &principal("alice"))).is_ok(),
                "{store}"
            );

            let guest = Principal {
                issuer: jazz::tools::identity::DEVICE_ACCOUNT_ISSUER.into(),
                subject: "6f9619ff-8b86-5011-b42d-00c04fc964ff".into(),
            };
            let found = |audience: Option<&str>, fresh_id: &mut dyn FnMut() -> Uuid| {
                let mut body = serde_json::json!({ "identity": guest });
                if let Some(audience) = audience {
                    body["audience"] = audience.into();
                }
                post(&storage, "found-local-first", body, fresh_id, 0).0
            };
            let here = found(None, &mut fresh_id);
            assert_eq!(here.status, 200, "{store}: {here:?}");
            assert_eq!(found(None, &mut fresh_id), here, "{store}");
            assert_eq!(
                found(Some(" "), &mut fresh_id),
                text(400, "invalid_local_first_audience"),
                "{store}"
            );
            let (external, _) = post(
                &storage,
                "found-local-first",
                serde_json::json!({ "identity": principal("carol") }),
                &mut fresh_id,
                0,
            );
            assert_eq!(
                external,
                text(400, "local_first_identity_required"),
                "{store}"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// `jazz.revokeUser` for alice records a mark that refuses her sessions
    /// authenticated before it and admits later ones; bob's are untouched.
    /// The mark never moves back, and recording a mark forgets those past
    /// their retention on this host's clock.
    ///
    /// ```
    /// backend ──revoke-sessions(alice, T)──► mark T
    /// alice session authenticated T-1 ──✗ refused     at T ──✓ admitted
    /// ```
    #[test]
    fn a_revocation_mark_refuses_an_older_admission() {
        fn check(store: &str, storage: Storage<impl SqlConnection + Send>) {
            let mut fresh_id = ids();
            let now = 10 * REVOCATION_MARK_RETENTION_MS;
            let (alice, bob) = (principal("alice"), principal("bob"));
            let (reply, effects) = post(
                &storage,
                "revoke-sessions",
                serde_json::json!({ "identity": alice, "revokedBefore": now }),
                &mut fresh_id,
                now,
            );
            assert_eq!(
                reply.body,
                RouteBody::Json(format!(
                    r#"{{"identity":{{"issuer":"jazz:app:test","subject":"alice"}},"revokedBefore":{now}}}"#
                )),
                "{store}"
            );
            assert_eq!(
                effects.sessions_revoked,
                Some((alice.clone(), now)),
                "{store}"
            );

            let mark = jazz::db::block_on(sessions_revoked_before(&storage, &alice)).unwrap();
            assert!(
                session_revoked(mark, now - 1),
                "{store}: older admission refused"
            );
            assert!(
                !session_revoked(mark, now),
                "{store}: a later one is admitted"
            );
            let bob_mark = jazz::db::block_on(sessions_revoked_before(&storage, &bob)).unwrap();
            assert!(!session_revoked(bob_mark, 0), "{store}: bob has no mark");

            // An earlier mark keeps the one in force.
            assert_eq!(
                jazz::db::block_on(revoke_sessions(&storage, &alice, now - 5, now)).unwrap(),
                now,
                "{store}"
            );
            // A mark past its retention is forgotten when the next is recorded.
            let long_ago = now - REVOCATION_MARK_RETENTION_MS - 1;
            jazz::db::block_on(revoke_sessions(&storage, &bob, long_ago, now)).unwrap();
            jazz::db::block_on(revoke_sessions(&storage, &alice, now, now)).unwrap();
            assert_eq!(
                jazz::db::block_on(sessions_revoked_before(&storage, &bob)).unwrap(),
                None,
                "{store}"
            );
            assert_eq!(
                jazz::db::block_on(sessions_revoked_before(&storage, &alice)).unwrap(),
                Some(now),
                "{store}"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A refused command writes nothing, also where the only transactions
    /// are scopes: a link request whose nonce is taken leaves the first
    /// intent as it was, and the candidate unassigned.
    #[test]
    fn a_refused_command_writes_nothing() {
        fn check(store: &str, storage: Storage<impl SqlConnection + Send>) {
            let alice = principal("alice");
            jazz::db::block_on(login_or_register(&storage, &alice, || {
                AccountId(Uuid::from_u128(1))
            }))
            .unwrap();
            let request = |candidate: &str, now: u64| AccountCommand::RequestLink {
                approver: alice.clone(),
                candidate: principal(candidate),
                nonce: Uuid::from_u128(9),
                now,
                expires_at: now + 10,
            };
            jazz::db::block_on(execute(&storage, &request("bob", 0))).unwrap();
            assert!(
                matches!(
                    jazz::db::block_on(execute(&storage, &request("mallory", 1))),
                    Err(RegistryError::Decision(AccountError::IdentifierCollision))
                ),
                "{store}"
            );
            let accepted = jazz::db::block_on(execute(
                &storage,
                &AccountCommand::AcceptLink {
                    candidate: principal("bob"),
                    nonce: Uuid::from_u128(9),
                    now: 2,
                },
            ))
            .unwrap();
            assert_eq!(
                assignment_of(accepted).account,
                AccountId(Uuid::from_u128(1)),
                "{store}"
            );
        }
        check("native", open_registry(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            open_registry(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A body that isn't JSON is refused 400, one that isn't the route's
    /// request 422, before the registry is read. Routes name the secret a
    /// host checks: vouching routes accept a backend client, link and
    /// revoke only the admin.
    #[test]
    fn bad_bodies_are_refused_and_routes_name_their_authority() {
        let storage = Storage::managed_emulation_in_memory().unwrap();
        jazz::db::block_on(open(&storage)).unwrap();
        let mut fresh_id = ids();
        let (syntax, _) = post_raw(&storage, b"{", &mut fresh_id);
        assert_eq!(syntax.status, 400);
        let (shape, _) = post_raw(
            &storage,
            br#"{"identity":{"issuer":"i","subject":"s"},"extra":1}"#,
            &mut fresh_id,
        );
        assert_eq!(shape.status, 422);

        for route in [
            AccountRoute::Resolve,
            AccountRoute::LoginOrRegister,
            AccountRoute::Link,
            AccountRoute::FoundDeviceAccount,
            AccountRoute::Revoke,
            AccountRoute::RevokeSessions,
        ] {
            assert_eq!(AccountRoute::from_path(route.path()), Some(route));
        }
        assert_eq!(AccountRoute::from_path("merge"), None);
        assert_eq!(
            AccountRoute::LoginOrRegister.authority(),
            RouteAuthority::VouchingBackend
        );
        assert_eq!(AccountRoute::Link.authority(), RouteAuthority::Admin);
        assert_eq!(
            AccountRoute::RevokeSessions.authority(),
            RouteAuthority::Admin
        );
    }

    /// `found-local-first` for another audience is refused by an encrypting
    /// app (E2EE protocol R5, R6), whether the audience is named or is
    /// another namespace's app id; the app's own namespace, and any
    /// namespace of an app that does not encrypt, are founded.
    #[test]
    fn found_device_account_in_another_namespace_is_refused_by_an_encrypting_app() {
        let storage = open_registry(Storage::open_in_memory().unwrap());
        let identity = |byte: u8| serde_json::json!({ "issuer": jazz::identity::DEVICE_ACCOUNT_ISSUER, "subject": Uuid::from_bytes([byte; 16]).to_string() });
        let found = |body: serde_json::Value, encrypts: bool| {
            let mut ids = Uuid::new_v4;
            let (reply, _) = jazz::db::block_on(serve(
                &storage,
                AccountRoute::FoundDeviceAccount,
                body.to_string().as_bytes(),
                RouteContext {
                    app_id: Uuid::from_u128(0xa11),
                    now_ms: 0,
                    fresh_id: &mut ids,
                    encrypts: &|| encrypts,
                },
            ));
            reply
        };
        let foreign =
            serde_json::json!({ "identity": identity(1), "audience": "https://other.example" });
        let refused = found(foreign.clone(), true);
        assert_eq!(refused.status, 400, "{refused:?}");
        assert!(
            matches!(&refused.body, RouteBody::Text(text) if text.contains("its own app id only")),
            "{refused:?}"
        );
        jazz::db::block_on(login(
            &storage,
            &serde_json::from_value(identity(1)).unwrap(),
        ))
        .expect_err("nothing was founded");

        assert_eq!(
            found(foreign, false).status,
            200,
            "an app without encryption"
        );
        let own = serde_json::json!({ "identity": identity(2) });
        assert_eq!(found(own, true).status, 200, "the app's own namespace");
    }
}
