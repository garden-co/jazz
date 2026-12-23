//! Post-quantum keys of device-account identities, and the stage that decides
//! what an Ed25519-only sign-in still gets.
//!
//! A device-account identity publishes its composite (ML-DSA-65 + Ed25519) key
//! once ([`jazz::tools::identity::DeviceAccountKeyPublish`]); every device of the
//! account derives the same key, so a second publish of it is a no-op and a
//! different key is refused. The key is kept per (subject, mechanism) in
//! `_jazz_host_device_account_keys`: the mechanism's id and version beside the
//! raw public key bytes. Both host tables are described in
//! `dev/proofs/server-host-tables.md` and pinned by
//! `fixtures/server-device-account-tables-v1/`.
//!
//! The stage ([`ClassicalKeys`]) is applied where the registry is reached:
//! socket admission and the account routes a backend forwards. Only
//! device-account identities are staged.

use jazz::account_registry::{AccountId, Principal};
use jazz::storage::{OptionalExtension, SqlConnection, Storage, ToSql};
use jazz::tools::identity::{
    DEVICE_ACCOUNT_ISSUER, DEVICE_ACCOUNT_KEY_MECHANISM, DEVICE_ACCOUNT_KEY_VERSION,
    SignInMechanism, VerifiedDeviceAccountKeyPublish,
};
use serde::{Deserialize, Serialize};

use super::accounts::{RegistryError, storage_error, unavailable};

pub(crate) const CREATE: &str = "
CREATE TABLE IF NOT EXISTS _jazz_host_device_account_keys (
    subject TEXT NOT NULL,
    mechanism TEXT NOT NULL,
    version INTEGER NOT NULL,
    public_key BLOB NOT NULL,
    PRIMARY KEY (subject, mechanism)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS _jazz_host_device_account_settings (
    name TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;
";

/// The row of `_jazz_host_device_account_settings` that holds the stage, as
/// [`ClassicalKeys::as_str`]. An app's core writes it at open ([`decide`]);
/// a store with no row (no app's core opened it yet) reads as `Accept`.
const CLASSICAL_KEYS_SETTING: &str = "classical-keys";

/// The refusal of an Ed25519-only sign-in, publish or link the stage does
/// not accept: HTTP 426 with this code, or this reason on a socket.
pub const POST_QUANTUM_REQUIRED: &str = "post_quantum_required";

/// What an Ed25519-only sign-in of a device-account identity still gets.
///
/// Ordered from least to most strict: a backend's setting only raises the
/// stage unless it explicitly allows lowering it ([`set_classical_keys`]).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "kebab-case")]
pub enum ClassicalKeys {
    /// Ed25519 or the composite key. What a store reads as before its core
    /// writes a stage, and what an app that already has device accounts gets.
    #[default]
    Accept,
    /// Ed25519 only for identities that never published a composite key.
    UnpublishedOnly,
    /// Only the composite key.
    Refuse,
}

impl ClassicalKeys {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::UnpublishedOnly => "unpublished-only",
            Self::Refuse => "refuse",
        }
    }

    pub fn admits_ed25519(self, published: bool) -> bool {
        match self {
            Self::Accept => true,
            Self::UnpublishedOnly => !published,
            Self::Refuse => false,
        }
    }
}

impl std::str::FromStr for ClassicalKeys {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        Ok(match text {
            "accept" => Self::Accept,
            "unpublished-only" => Self::UnpublishedOnly,
            "refuse" => Self::Refuse,
            other => {
                return Err(format!(
                    "invalid classicalKeys {other:?}: expected \"accept\", \"unpublished-only\" or \"refuse\""
                ));
            }
        })
    }
}

/// A published key, as `device-account-key` answers it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishedKey {
    pub mechanism: String,
    pub version: u32,
    /// base64url, unpadded.
    pub public_key: String,
}

impl PublishedKey {
    pub fn bytes(&self) -> Option<Vec<u8>> {
        use base64::Engine as _;
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&self.public_key)
            .ok()
    }
}

/// `device-account-keys`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KeyCounts {
    pub total: u64,
    pub published: u64,
    pub unpublished: u64,
    pub classical_keys: ClassicalKeys,
}

impl KeyCounts {
    /// `unpublished` is the rest of `total`.
    pub fn new(total: u64, published: u64, classical_keys: ClassicalKeys) -> Self {
        Self {
            total,
            published,
            unpublished: total.saturating_sub(published),
            classical_keys,
        }
    }
}

/// The stage and, under `refuse`, whether any account is unpublished when
/// that can be established with bounded work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StageSummary {
    pub classical_keys: ClassicalKeys,
    pub unpublished_remain: Option<bool>,
}

pub async fn stage_summary(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<StageSummary, RegistryError> {
    let classical_keys = classical_keys(storage).await?;
    let unpublished_remain = if classical_keys == ClassicalKeys::Refuse {
        // Skip the summary once proving absence would require walking more
        // than 128 identities. SQLite evaluates only the selected CASE arm.
        let mut statement = storage
            .prepare(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM _jazz_host_account_identities \
                 WHERE issuer = ?1 LIMIT 1 OFFSET 128) THEN NULL ELSE EXISTS \
                 (SELECT 1 FROM _jazz_host_account_identities AS i \
                  WHERE i.issuer = ?1 AND NOT EXISTS \
                  (SELECT 1 FROM _jazz_host_device_account_keys AS k WHERE k.subject = i.subject)) END",
                true,
            )
            .map_err(unavailable)?;
        statement
            .query_row([DEVICE_ACCOUNT_ISSUER], |row| row.get(0))
            .await
            .map_err(unavailable)?
    } else {
        None
    };
    Ok(StageSummary {
        classical_keys,
        unpublished_remain,
    })
}

/// What a verified publish did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublishOutcome {
    /// The key is the identity's (stored now or before); its account, if a
    /// sign-in founded one yet.
    Published(Option<AccountId>),
    /// The identity published another key.
    Conflict,
    /// The stage refuses a first key for an identity that signed in before.
    Refused,
}

pub async fn published_key(
    storage: &Storage<impl SqlConnection + Send>,
    subject: &str,
) -> Result<Option<PublishedKey>, RegistryError> {
    stored_key(storage, subject).await.map_err(unavailable)
}

async fn stored_key(
    storage: &Storage<impl SqlConnection + Send>,
    subject: &str,
) -> Result<Option<PublishedKey>, jazz::storage::SqlError> {
    use base64::Engine as _;
    let row = async {
        let mut statement = storage.prepare(
            "SELECT version, public_key FROM _jazz_host_device_account_keys \
             WHERE subject = ?1 AND mechanism = ?2",
            true,
        )?;
        statement
            .query_row([subject, DEVICE_ACCOUNT_KEY_MECHANISM], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .await
            .optional()
    }
    .await?;
    Ok(row.map(|(version, key)| PublishedKey {
        mechanism: DEVICE_ACCOUNT_KEY_MECHANISM.to_owned(),
        version: u32::try_from(version).unwrap_or(u32::MAX),
        public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key),
    }))
}

/// The stage the app's backend last set ([`set_classical_keys`]), or the
/// one its core decided (`decide`).
pub async fn classical_keys(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<ClassicalKeys, RegistryError> {
    let value = stored_classical_keys(storage).await.map_err(unavailable)?;
    // A value this build doesn't know fails closed, not back to "accept".
    value.map_or(Ok(ClassicalKeys::Accept), |value| {
        value.parse().map_err(unavailable)
    })
}

async fn stored_classical_keys(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<Option<String>, jazz::storage::SqlError> {
    let mut statement = storage.prepare(
        "SELECT value FROM _jazz_host_device_account_settings WHERE name = ?1",
        true,
    )?;
    statement
        .query_row([CLASSICAL_KEYS_SETTING], |row| row.get::<_, String>(0))
        .await
        .optional()
}

/// The stage a new app starts at: stored by its first device-account
/// founding (`store_new_app_stage`) when no stage is stored by then.
pub const NEW_APP_STAGE: ClassicalKeys = ClassicalKeys::Refuse;

/// Inside the caller's transaction, when an app's core opens, with no stage
/// stored: store `configured` (the stage the app's backend opened its
/// in-process core with); else, for a registry that already holds a
/// device-account identity (an existing app, upgraded), store
/// [`ClassicalKeys::Accept`], so it refuses no one it admitted before; else
/// store nothing. A new app's stage is decided at its first device-account
/// founding instead ([`store_new_app_stage`]), so a backend's setting sent
/// before any sign-in wins, and an open by a preview, a CLI deploy or a
/// restart locks nothing in. The stage stored now, or `None`.
pub(crate) async fn decide(
    storage: &Storage<impl SqlConnection + Send>,
    configured: Option<ClassicalKeys>,
) -> Result<Option<ClassicalKeys>, jazz::db::Error> {
    storage.execute_batch(CREATE).await.map_err(storage_error)?;
    if stored_classical_keys(storage)
        .await
        .map_err(storage_error)?
        .is_some()
    {
        return Ok(None);
    }
    if let Some(stage) = configured {
        store_classical_keys(storage, stage, false).await?;
        return Ok(Some(stage));
    }
    let holds_device_accounts = async {
        // A store whose registry was never opened holds no one.
        let mut registry = storage.prepare(
            "SELECT count(*) > 0 FROM sqlite_master \
             WHERE type = 'table' AND name = '_jazz_host_account_identities'",
            true,
        )?;
        if !registry.query_row([], |row| row.get::<_, bool>(0)).await? {
            return Ok(false);
        }
        let mut statement = storage.prepare(
            "SELECT EXISTS (SELECT 1 FROM _jazz_host_account_identities WHERE issuer = ?1)",
            true,
        )?;
        statement
            .query_row([DEVICE_ACCOUNT_ISSUER], |row| row.get::<_, bool>(0))
            .await
    }
    .await
    .map_err(storage_error)?;
    if !holds_device_accounts {
        return Ok(None);
    }
    store_classical_keys(storage, ClassicalKeys::Accept, false).await?;
    Ok(Some(ClassicalKeys::Accept))
}

/// Inside the transaction that founds a device-account identity: store
/// [`NEW_APP_STAGE`] unless a stage is stored already, in one statement, so
/// a backend's setting stored first wins and two first foundings store it
/// once. (Every founding runs it; only the first can store anything, since
/// a registry holding a device account always holds a stage: this one, or
/// the one its core stored at open.)
pub(crate) async fn store_new_app_stage(
    storage: &Storage<impl SqlConnection>,
) -> Result<(), jazz::storage::SqlError> {
    storage.execute_batch(CREATE).await?;
    let mut statement = storage.prepare(
        "INSERT INTO _jazz_host_device_account_settings (name, value) VALUES (?1, ?2) \
         ON CONFLICT (name) DO NOTHING",
        true,
    )?;
    statement
        .execute([CLASSICAL_KEYS_SETTING, NEW_APP_STAGE.as_str()])
        .await
        .map(|_| ())
}

/// Store `stage`. Unless `allow_lowering`, a stage less strict than the one
/// stored is ignored and the stored one stays, so a backend starting with an
/// older setting (a stale deploy, a preview) can't quietly lower it. A stored
/// value this build doesn't know counts as the strictest.
pub async fn set_classical_keys(
    storage: &Storage<impl SqlConnection + Send>,
    stage: ClassicalKeys,
    allow_lowering: bool,
) -> Result<(), RegistryError> {
    storage
        .scope("jazz_device_account_settings", async |storage| {
            store_classical_keys(storage, stage, allow_lowering).await
        })
        .await
        .map_err(unavailable)
}

pub(crate) async fn store_classical_keys(
    storage: &Storage<impl SqlConnection + Send>,
    stage: ClassicalKeys,
    allow_lowering: bool,
) -> Result<(), jazz::db::Error> {
    // One statement, so a concurrent raise can't be undone by a read-then-write.
    const SET: &str = "INSERT INTO _jazz_host_device_account_settings (name, value) VALUES (?1, ?2) \
         ON CONFLICT (name) DO UPDATE SET value = excluded.value";
    const RAISE: &str = "INSERT INTO _jazz_host_device_account_settings (name, value) VALUES (?1, ?2) \
         ON CONFLICT (name) DO UPDATE SET value = excluded.value \
         WHERE (CASE excluded.value WHEN 'accept' THEN 0 WHEN 'unpublished-only' THEN 1 \
                WHEN 'refuse' THEN 2 ELSE 3 END) \
             > (CASE _jazz_host_device_account_settings.value WHEN 'accept' THEN 0 \
                WHEN 'unpublished-only' THEN 1 WHEN 'refuse' THEN 2 ELSE 3 END)";
    async {
        let mut statement = storage.prepare(if allow_lowering { SET } else { RAISE }, true)?;
        statement
            .execute([CLASSICAL_KEYS_SETTING, stage.as_str()])
            .await
            .map(|_| ())
    }
    .await
    .map_err(storage_error)
}

pub async fn counts(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<KeyCounts, RegistryError> {
    let count = async |sql: &str, issuer: Option<&str>| -> Result<u64, RegistryError> {
        let mut statement = storage.prepare(sql, true).map_err(unavailable)?;
        let n: i64 = match issuer {
            Some(issuer) => statement.query_row([issuer], |row| row.get(0)).await,
            None => statement.query_row([], |row| row.get(0)).await,
        }
        .map_err(unavailable)?;
        u64::try_from(n).map_err(unavailable)
    };
    let total = count(
        "SELECT count(*) FROM _jazz_host_account_identities WHERE issuer = ?1",
        Some(DEVICE_ACCOUNT_ISSUER),
    )
    .await?;
    // Of those device accounts, how many published: a key whose identity has
    // no account yet (a sign-in hasn't founded it) isn't counted until then.
    let published = count(
        "SELECT count(*) FROM _jazz_host_device_account_keys AS k WHERE EXISTS \
         (SELECT 1 FROM _jazz_host_account_identities AS i \
          WHERE i.issuer = ?1 AND i.subject = k.subject)",
        Some(DEVICE_ACCOUNT_ISSUER),
    )
    .await?;
    Ok(KeyCounts::new(
        total,
        published,
        classical_keys(storage).await?,
    ))
}

/// Store a verified publish in its own scope (see `apply_publish`).
pub async fn publish(
    storage: &Storage<impl SqlConnection + Send>,
    verified: &VerifiedDeviceAccountKeyPublish,
) -> Result<PublishOutcome, RegistryError> {
    storage
        .scope("jazz_device_account_key_publish", async |storage| {
            apply_publish(storage, verified).await
        })
        .await
        .map_err(unavailable)?
}

/// Inside the caller's transaction: the same key again answers as before; a
/// different key is a conflict. A publish only stores the key: it never
/// founds an account, which a sign-in does, in the client's namespace. A
/// first key of an identity the registry doesn't know is stored under every
/// stage (nothing was ever signed in as it); for one that signed in before,
/// the stage decides whether its Ed25519 attestation still counts
/// ([`ClassicalKeys::Refuse`] refuses it). The answer names the identity's
/// account where it has one.
pub(crate) async fn apply_publish(
    storage: &Storage<impl SqlConnection + Send>,
    verified: &VerifiedDeviceAccountKeyPublish,
) -> Result<Result<PublishOutcome, RegistryError>, jazz::db::Error> {
    let principal = Principal {
        issuer: DEVICE_ACCOUNT_ISSUER.to_owned(),
        subject: verified.subject.clone(),
    };
    let existing = stored_key(storage, &verified.subject)
        .await
        .map_err(storage_error)?;
    let assigned = match super::accounts::login(storage, &principal).await {
        Ok(assignment) => Some(assignment.account),
        Err(RegistryError::Decision(jazz::account_registry::AccountError::NotAssigned)) => None,
        Err(error) => return Ok(Err(error)),
    };
    if let Some(existing) = existing {
        if existing.bytes().as_deref() != Some(&verified.public_key[..]) {
            return Ok(Ok(PublishOutcome::Conflict));
        }
        return Ok(Ok(PublishOutcome::Published(assigned)));
    }
    if assigned.is_some() {
        match classical_keys(storage).await {
            Ok(stage) if !stage.admits_ed25519(false) => return Ok(Ok(PublishOutcome::Refused)),
            Ok(_) => {}
            Err(error) => return Ok(Err(error)),
        }
    }
    if !insert_key(storage, verified).await? {
        // Another publish stored a key for the identity since it was read:
        // the same key is the same account, another is a conflict (409),
        // never a storage failure.
        let stored = stored_key(storage, &verified.subject)
            .await
            .map_err(storage_error)?;
        if stored.and_then(|key| key.bytes()).as_deref() != Some(&verified.public_key[..]) {
            return Ok(Ok(PublishOutcome::Conflict));
        }
    }
    Ok(Ok(PublishOutcome::Published(assigned)))
}

/// Store the identity's key unless one is stored already; whether it stored.
async fn insert_key(
    storage: &Storage<impl SqlConnection + Send>,
    verified: &VerifiedDeviceAccountKeyPublish,
) -> Result<bool, jazz::db::Error> {
    async {
        let mut statement = storage.prepare(
            "INSERT INTO _jazz_host_device_account_keys (subject, mechanism, version, public_key) \
             VALUES (?1, ?2, ?3, ?4) ON CONFLICT (subject, mechanism) DO NOTHING",
            true,
        )?;
        statement
            .execute([
                &verified.subject as &dyn ToSql,
                &DEVICE_ACCOUNT_KEY_MECHANISM,
                &i64::from(DEVICE_ACCOUNT_KEY_VERSION),
                &verified.public_key,
            ])
            .await
    }
    .await
    .map(|inserted| inserted > 0)
    .map_err(storage_error)
}

/// Whether the stage accepts a proof of `principal` made with `mechanism`.
/// Only device-account identities are staged, and a composite proof always
/// counts (it was verified against the published key). The stored `stage`,
/// and whether the identity `published` a composite key, are read only when
/// they matter.
pub async fn admits<E>(
    principal: &Principal,
    mechanism: SignInMechanism,
    stage: impl AsyncFnOnce() -> Result<ClassicalKeys, E>,
    published: impl AsyncFnOnce() -> Result<bool, E>,
) -> Result<bool, E> {
    if principal.issuer != DEVICE_ACCOUNT_ISSUER || mechanism == SignInMechanism::Composite {
        return Ok(true);
    }
    let stage = stage().await?;
    let published = stage == ClassicalKeys::UnpublishedOnly && published().await?;
    Ok(stage.admits_ed25519(published))
}

/// [`admits`] over the stage and keys in `storage`.
pub async fn stage_admits(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
    mechanism: SignInMechanism,
) -> Result<bool, RegistryError> {
    admits(
        principal,
        mechanism,
        async || classical_keys(storage).await,
        async || Ok(published_key(storage, &principal.subject).await?.is_some()),
    )
    .await
}

/// Whether a backend's word for a device account counts
/// (`deviceAccountVouched`), given what the registry's `login` answers for it
/// and whether it `published` a key: only once the account was founded or has
/// its key. Before that, [`apply_publish`] takes its first key on an Ed25519
/// attestation under every stage, which holds only while nothing is served as
/// it. (A revoked identity is known too: it is refused as revoked.)
pub async fn vouchable<E: From<RegistryError>>(
    login: Result<jazz::account_registry::Assignment, RegistryError>,
    published: impl AsyncFnOnce() -> Result<bool, E>,
) -> Result<bool, E> {
    use jazz::account_registry::AccountError;
    match login {
        Ok(_) | Err(RegistryError::Decision(AccountError::NotAuthorized)) => Ok(true),
        Err(RegistryError::Decision(AccountError::NotAssigned)) => published().await,
        Err(error) => Err(error.into()),
    }
}

/// Whether a session of `principal` that the backend states, and vouches for
/// or not, is admitted: it carries no proof, so it counts as an Ed25519 one
/// unless the backend's word does.
pub async fn stated_admits(
    storage: &Storage<impl SqlConnection + Send>,
    principal: &Principal,
    vouched: bool,
) -> Result<bool, RegistryError> {
    if stage_admits(storage, principal, SignInMechanism::Ed25519).await? {
        return Ok(true);
    }
    if !vouched {
        return Ok(false);
    }
    let login = super::accounts::login(storage, principal).await;
    vouchable(login, async || {
        Ok(published_key(storage, &principal.subject).await?.is_some())
    })
    .await
}

#[cfg(test)]
mod tests {
    //! On both store owners: the native SQLite owner and the emulated
    //! Durable Object SQL.

    use super::*;
    use crate::portable::accounts::{self, AccountRoute, RouteBody, RouteContext};
    use crate::portable::guest::{GuestRefusal, admit_guest};
    use jazz::ids::AuthorSubject;
    use jazz::tools::AppId;
    use jazz::tools::identity::{
        self, DeviceAccountKeyPublish, mint_jazz_composite_token_at,
        mint_jazz_self_signed_token_at, sign_device_account_key_publish,
        sign_device_account_key_publish_with_ml_dsa_seed,
    };

    const NOW: u64 = 1_800_000_000;
    const STAGES: [ClassicalKeys; 3] = [
        ClassicalKeys::Accept,
        ClassicalKeys::UnpublishedOnly,
        ClassicalKeys::Refuse,
    ];

    fn app() -> AppId {
        AppId::from_string("6b0c3f8e-2d9a-4f61-9a57-1c2e3d4f5a6b").unwrap()
    }

    /// A registry whose stage starts at "accept" (as an app keeping older
    /// clients sets it), so each test sets the stage it is about; the new
    /// app's stage is the subject of `core_deploy_tests`.
    fn native() -> Storage<impl SqlConnection + Send> {
        let storage = Storage::open_in_memory().unwrap();
        jazz::db::block_on(accounts::open(&storage)).unwrap();
        jazz::db::block_on(set_classical_keys(&storage, ClassicalKeys::Accept, true)).unwrap();
        storage
    }

    fn emulated() -> Storage<impl SqlConnection + Send> {
        let storage = Storage::managed_emulation_in_memory().unwrap();
        jazz::db::block_on(accounts::open(&storage)).unwrap();
        jazz::db::block_on(set_classical_keys(&storage, ClassicalKeys::Accept, true)).unwrap();
        storage
    }

    fn subject(seed: &[u8; 32]) -> String {
        identity::derive_user_id(seed).to_string()
    }

    fn peer(seed: &[u8; 32]) -> AuthorSubject {
        let subject = subject(seed);
        AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &subject)
            .unwrap()
            .with_account(jazz::account_registry::device_account_id(
                *app().uuid(),
                &subject,
            ))
    }

    fn publish_body(seed: &[u8; 32]) -> DeviceAccountKeyPublish {
        sign_device_account_key_publish(seed, &app().to_string(), NOW).unwrap()
    }

    /// A configured stage is stored only while none is: a stored stage,
    /// set or decided, stays.
    #[test]
    fn a_configured_stage_never_replaces_a_stored_one() {
        fn check(name: &str, storage: &Storage<impl SqlConnection + Send>) {
            let decide = |configured| {
                jazz::db::block_on(
                    storage.scope("test_decide", async |conn| decide(conn, configured).await),
                )
                .unwrap()
            };
            assert_eq!(
                decide(Some(ClassicalKeys::UnpublishedOnly)),
                Some(ClassicalKeys::UnpublishedOnly),
                "{name}"
            );
            assert_eq!(decide(Some(ClassicalKeys::Accept)), None, "{name}");
            assert_eq!(decide(None), None, "{name}");
            assert_eq!(
                jazz::db::block_on(classical_keys(storage)).unwrap(),
                ClassicalKeys::UnpublishedOnly,
                "{name}"
            );
        }
        // Stores with no stage yet (the other tests' stores start at accept).
        fn fresh<C: SqlConnection + Send>(storage: Storage<C>) -> Storage<C> {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            storage
        }
        check("native", &fresh(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            &fresh(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A socket sign-in on a new app's store, with no stage set by a
    /// backend: what a client's first and later sign-ins get.
    fn sign_in_unset(
        storage: &Storage<impl SqlConnection + Send>,
        seed: &[u8; 32],
        composite: bool,
    ) -> Result<(), GuestRefusal> {
        let audience = app().to_string();
        let token = if composite {
            mint_jazz_composite_token_at(seed, &audience, 3600, NOW).unwrap()
        } else {
            mint_jazz_self_signed_token_at(seed, DEVICE_ACCOUNT_ISSUER, &audience, 3600, NOW)
                .unwrap()
        };
        jazz::db::block_on(admit_guest(
            storage,
            &token,
            peer(seed),
            None,
            None,
            app(),
            NOW,
            &|| false,
        ))
        .map(|_| ())
    }

    /// A new app (no stage stored or set) whose first user signs in from a
    /// client that predates post-quantum keys (an Ed25519-only proof, no
    /// publish): its founding stores [`NEW_APP_STAGE`], `refuse`, in the
    /// same transaction, so that client's next sign-in is refused
    /// `post_quantum_required`. An app that must keep older clients sets
    /// `accept` before its first user.
    #[test]
    fn a_new_apps_classical_first_user_is_refused_after_its_founding() {
        fn check<C: SqlConnection + Send>(name: &str, storage: Storage<C>) {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            let first = [21u8; 32];
            sign_in_unset(&storage, &first, false)
                .unwrap_or_else(|error| panic!("{name}: first sign-in: {error}"));
            assert_eq!(
                jazz::db::block_on(classical_keys(&storage)).unwrap(),
                ClassicalKeys::Refuse,
                "{name}: the founding decided the new app's stage"
            );
            assert!(
                matches!(
                    sign_in_unset(&storage, &first, false),
                    Err(GuestRefusal::PostQuantumRequired)
                ),
                "{name}: the first user's next Ed25519 sign-in"
            );
        }
        check("native", Storage::open_in_memory().unwrap());
        check(
            "durable object emulation",
            Storage::managed_emulation_in_memory().unwrap(),
        );
    }

    /// The same first user, updated: a current client publishes its
    /// composite key before signing in, but under `refuse` an
    /// Ed25519-attested first key for an identity that already has an
    /// account does not count, so the publish is refused (426
    /// `post_quantum_required`, the client's
    /// `DeviceAccountUpdateRequiredError`) and its composite sign-in is an
    /// unknown key. The account needs the backend to lower the stage
    /// ([`a_locked_out_founder_recovers_once_the_stage_is_lowered`]).
    #[test]
    fn a_classical_founders_publish_is_refused_once_updated() {
        fn check<C: SqlConnection + Send>(name: &str, storage: Storage<C>) {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            let founder = [24u8; 32];
            sign_in_unset(&storage, &founder, false)
                .unwrap_or_else(|error| panic!("{name}: founding: {error}"));
            let refused = jazz::db::block_on(accounts::publish_device_account_key_route(
                &storage,
                publish_body(&founder),
                *app().uuid(),
                NOW,
            ))
            .unwrap_err();
            assert_eq!(
                (refused.status, refused.body_text()),
                (426, r#"{"error":"post_quantum_required"}"#.to_owned()),
                "{name}"
            );
            assert!(
                jazz::db::block_on(published_key(&storage, &subject(&founder)))
                    .unwrap()
                    .is_none(),
                "{name}: no key stored"
            );
            assert!(sign_in_unset(&storage, &founder, true).is_err(), "{name}");
        }
        check("native", Storage::open_in_memory().unwrap());
        check(
            "durable object emulation",
            Storage::managed_emulation_in_memory().unwrap(),
        );
    }

    /// Recovery for an account locked out that way: the backend lowers the
    /// stage on purpose to `unpublished-only` (`setClassicalKeys`,
    /// `allowLowering`); the updated client's publish then succeeds and it
    /// signs in with its composite key, which raising back to `refuse` keeps
    /// working.
    #[test]
    fn a_locked_out_founder_recovers_once_the_stage_is_lowered() {
        fn check<C: SqlConnection + Send>(name: &str, storage: Storage<C>) {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            let founder = [25u8; 32];
            sign_in_unset(&storage, &founder, false).unwrap();
            let publish_now = || {
                jazz::db::block_on(accounts::publish_device_account_key_route(
                    &storage,
                    publish_body(&founder),
                    *app().uuid(),
                    NOW,
                ))
            };
            assert_eq!(publish_now().unwrap_err().status, 426, "{name}: locked out");
            jazz::db::block_on(set_classical_keys(
                &storage,
                ClassicalKeys::UnpublishedOnly,
                true,
            ))
            .unwrap();
            publish_now().unwrap_or_else(|failure| panic!("{name}: {failure:?}"));
            sign_in_unset(&storage, &founder, true)
                .unwrap_or_else(|error| panic!("{name}: composite: {error}"));
            jazz::db::block_on(set_classical_keys(&storage, ClassicalKeys::Refuse, false)).unwrap();
            sign_in_unset(&storage, &founder, true)
                .unwrap_or_else(|error| panic!("{name}: composite under refuse: {error}"));
        }
        check("native", Storage::open_in_memory().unwrap());
        check(
            "durable object emulation",
            Storage::managed_emulation_in_memory().unwrap(),
        );
    }

    /// An app upgraded from a release before the stage, whose registry holds only external
    /// logins (no device account) stores no stage when its core opens, so
    /// its first device-account founding, by an older client too, stores
    /// [`NEW_APP_STAGE`] as a new app's does: such an app sets `accept`
    /// before it if it must keep older clients.
    #[test]
    fn an_existing_app_without_device_accounts_stores_no_stage_at_open() {
        fn check<C: SqlConnection + Send>(name: &str, storage: Storage<C>) {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            jazz::db::block_on(accounts::login_or_register(
                &storage,
                &Principal {
                    issuer: "https://issuer.example".into(),
                    subject: "alice".into(),
                },
                || AccountId(uuid::Uuid::new_v4()),
            ))
            .unwrap();
            let decided = jazz::db::block_on(
                storage.scope("test_decide", async |conn| decide(conn, None).await),
            )
            .unwrap();
            assert_eq!(decided, None, "{name}");
            sign_in_unset(&storage, &[26u8; 32], false).unwrap();
            assert_eq!(
                jazz::db::block_on(classical_keys(&storage)).unwrap(),
                NEW_APP_STAGE,
                "{name}"
            );
        }
        check("native", Storage::open_in_memory().unwrap());
        check(
            "durable object emulation",
            Storage::managed_emulation_in_memory().unwrap(),
        );
    }

    /// A new app whose first user founds with a post-quantum (composite)
    /// sign-in locks [`NEW_APP_STAGE`], and a later Ed25519-only sign-in of
    /// a new identity is refused.
    #[test]
    fn a_new_apps_post_quantum_first_user_locks_refuse() {
        fn check<C: SqlConnection + Send>(name: &str, storage: Storage<C>) {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            let (first, older) = ([22u8; 32], [23u8; 32]);
            jazz::db::block_on(accounts::publish_device_account_key_route(
                &storage,
                publish_body(&first),
                *app().uuid(),
                NOW,
            ))
            .unwrap_or_else(|failure| panic!("{name}: publish: {failure:?}"));
            sign_in_unset(&storage, &first, true)
                .unwrap_or_else(|error| panic!("{name}: first sign-in: {error}"));
            assert_eq!(
                jazz::db::block_on(classical_keys(&storage)).unwrap(),
                NEW_APP_STAGE,
                "{name}"
            );
            assert!(
                matches!(
                    sign_in_unset(&storage, &older, false),
                    Err(GuestRefusal::PostQuantumRequired)
                ),
                "{name}: an older client after a post-quantum first user"
            );
        }
        check("native", Storage::open_in_memory().unwrap());
        check(
            "durable object emulation",
            Storage::managed_emulation_in_memory().unwrap(),
        );
    }

    fn set(storage: &Storage<impl SqlConnection + Send>, stage: ClassicalKeys) {
        jazz::db::block_on(set_classical_keys(storage, stage, true)).unwrap();
    }

    /// A publish once the app's backend set `stage`.
    fn publish(
        storage: &Storage<impl SqlConnection + Send>,
        body: &DeviceAccountKeyPublish,
        stage: ClassicalKeys,
    ) -> Result<accounts::PublishDeviceAccountKeyResponse, accounts::RouteFailure> {
        set(storage, stage);
        jazz::db::block_on(accounts::publish_device_account_key_route(
            storage,
            body.clone(),
            *app().uuid(),
            NOW,
        ))
    }

    /// A socket sign-in with an Ed25519 proof, or with a composite one, once
    /// the app's backend set `stage`.
    fn sign_in(
        storage: &Storage<impl SqlConnection + Send>,
        seed: &[u8; 32],
        composite: bool,
        stage: ClassicalKeys,
    ) -> Result<(), GuestRefusal> {
        let audience = app().to_string();
        let token = if composite {
            mint_jazz_composite_token_at(seed, &audience, 3600, NOW).unwrap()
        } else {
            mint_jazz_self_signed_token_at(seed, DEVICE_ACCOUNT_ISSUER, &audience, 3600, NOW)
                .unwrap()
        };
        set(storage, stage);
        jazz::db::block_on(admit_guest(
            storage,
            &token,
            peer(seed),
            None,
            None,
            app(),
            NOW,
            &|| false,
        ))
        .map(|_| ())
    }

    /// Every device of an account derives the same key, so publishing it
    /// again (a second device, a lost reply) answers the same account; a
    /// different key for the identity is refused and leaves the first.
    #[test]
    fn the_same_key_again_is_a_no_op_and_a_different_key_is_refused() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let alice = [1u8; 32];
            let first = publish(&storage, &publish_body(&alice), ClassicalKeys::Accept)
                .unwrap_or_else(|failure| panic!("{name}: {failure:?}"));
            let again = publish(&storage, &publish_body(&alice), ClassicalKeys::Accept).unwrap();
            assert_eq!(again.account, first.account, "{name}");
            let other = sign_device_account_key_publish_with_ml_dsa_seed(
                &alice,
                &[9u8; 32],
                &app().to_string(),
                NOW,
            )
            .unwrap();
            let refused = publish(&storage, &other, ClassicalKeys::Accept).unwrap_err();
            assert_eq!(
                (refused.status, refused.body_text()),
                (409, r#"{"error":"device_account_key_conflict"}"#.to_owned()),
                "{name}"
            );
            let kept = jazz::db::block_on(published_key(&storage, &subject(&alice)))
                .unwrap()
                .unwrap();
            assert_eq!(
                kept.public_key,
                publish_body(&alice).public_key,
                "{name}: the first key stays"
            );
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// An Ed25519-only sign-in under each stage, for an identity that
    /// published and one that did not; a composite sign-in of a published
    /// identity always works, and of an unpublished one is an unknown key.
    #[test]
    fn the_stage_decides_what_an_ed25519_sign_in_gets() {
        for stage in STAGES {
            matrix("native", &native(), stage);
            matrix("durable object emulation", &emulated(), stage);
        }
    }

    fn matrix(name: &str, storage: &Storage<impl SqlConnection + Send>, stage: ClassicalKeys) {
        let (published, unpublished) = ([2u8; 32], [3u8; 32]);
        // Both signed in before the stage changed; one published since.
        sign_in(storage, &published, false, ClassicalKeys::Accept).unwrap();
        sign_in(storage, &unpublished, false, ClassicalKeys::Accept).unwrap();
        publish(storage, &publish_body(&published), ClassicalKeys::Accept).unwrap();

        let refused = |result: Result<(), GuestRefusal>| {
            matches!(result, Err(GuestRefusal::PostQuantumRequired))
        };
        let (expect_published, expect_unpublished) = match stage {
            ClassicalKeys::Accept => (true, true),
            ClassicalKeys::UnpublishedOnly => (false, true),
            ClassicalKeys::Refuse => (false, false),
        };
        let result = sign_in(storage, &published, false, stage);
        assert_eq!(
            result.is_ok(),
            expect_published,
            "{name} {stage:?}: published, Ed25519"
        );
        assert!(result.is_ok() || refused(result), "{name} {stage:?}");
        let result = sign_in(storage, &unpublished, false, stage);
        assert_eq!(
            result.is_ok(),
            expect_unpublished,
            "{name} {stage:?}: unpublished, Ed25519"
        );
        assert!(result.is_ok() || refused(result), "{name} {stage:?}");

        sign_in(storage, &published, true, stage)
            .unwrap_or_else(|error| panic!("{name} {stage:?}: published, composite: {error}"));
        let unknown = sign_in(storage, &unpublished, true, stage).unwrap_err();
        assert!(
            unknown.to_string().contains("unknown key"),
            "{name} {stage:?}: {unknown}"
        );
    }

    /// Under "refuse", a device restored from the secret of an account that
    /// published republishes (200: its key matches) and signs in with the
    /// composite. A brand-new identity's publish stores its key and founds
    /// nothing (no account yet); its composite sign-in founds the account,
    /// which a publish then names. A first key for an identity that signed in
    /// with Ed25519 before is refused.
    #[test]
    fn refuse_admits_restored_and_new_accounts_through_the_composite() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let (restored, new, legacy) = ([4u8; 32], [5u8; 32], [6u8; 32]);
            sign_in(&storage, &restored, false, ClassicalKeys::Accept).unwrap();
            let first = publish(&storage, &publish_body(&restored), ClassicalKeys::Accept).unwrap();
            let again = publish(&storage, &publish_body(&restored), ClassicalKeys::Refuse)
                .unwrap_or_else(|failure| panic!("{name}: {failure:?}"));
            assert_eq!(again.account, first.account, "{name}");
            sign_in(&storage, &restored, true, ClassicalKeys::Refuse)
                .unwrap_or_else(|error| panic!("{name}: restored: {error}"));

            let stored = publish(&storage, &publish_body(&new), ClassicalKeys::Refuse)
                .unwrap_or_else(|failure| panic!("{name}: new: {failure:?}"));
            assert_eq!(stored.account, None, "{name}: a publish founds nothing");
            sign_in(&storage, &new, true, ClassicalKeys::Refuse)
                .unwrap_or_else(|error| panic!("{name}: new: {error}"));
            let founded = publish(&storage, &publish_body(&new), ClassicalKeys::Refuse).unwrap();
            assert_eq!(
                founded.account.map(AccountId),
                peer(&new).account_id(),
                "{name}: its sign-in founded it"
            );

            sign_in(&storage, &legacy, false, ClassicalKeys::Accept).unwrap();
            let refused =
                publish(&storage, &publish_body(&legacy), ClassicalKeys::Refuse).unwrap_err();
            assert_eq!(refused.status, 426, "{name}");
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// Under `refuse`, a backend's word counts for an account the core knows:
    /// founded, or with a published key. Whoever holds only the Ed25519 key of
    /// an account it admits this way can't publish a first key for it, or
    /// another one.
    ///
    /// | founded | key published | vouched session | publishing a new key |
    /// | ------- | ------------- | --------------- | -------------------- |
    /// | yes     | yes           | admitted        | 409                  |
    /// | yes     | no            | admitted        | 426                  |
    /// | no      | yes           | admitted        | 409                  |
    /// | no      | no            | refused         | 200                  |
    #[test]
    fn a_backend_vouches_only_for_an_account_the_core_knows() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            jazz::db::block_on(accounts::open(&storage)).unwrap();
            for (seed, founded, published, admitted, answer) in [
                ([31u8; 32], true, true, true, 409),
                ([32u8; 32], true, false, true, 426),
                ([33u8; 32], false, true, true, 409),
                ([34u8; 32], false, false, false, 200),
            ] {
                let case = format!("{name}: founded {founded}, published {published}");
                if founded {
                    sign_in(&storage, &seed, false, ClassicalKeys::Accept).unwrap();
                }
                if published {
                    publish(&storage, &publish_body(&seed), ClassicalKeys::Accept).unwrap();
                }
                set(&storage, ClassicalKeys::Refuse);
                let principal = Principal {
                    issuer: DEVICE_ACCOUNT_ISSUER.to_owned(),
                    subject: subject(&seed),
                };
                let stated = |vouched| {
                    jazz::db::block_on(stated_admits(&storage, &principal, vouched)).unwrap()
                };
                assert_eq!(stated(true), admitted, "{case}");
                assert!(!stated(false), "{case}: without the backend's word");
                let another = sign_device_account_key_publish_with_ml_dsa_seed(
                    &seed,
                    &[0x99; 32],
                    &app().to_string(),
                    NOW,
                )
                .unwrap();
                let status = match publish(&storage, &another, ClassicalKeys::Refuse) {
                    Ok(_) => 200,
                    Err(refused) => refused.status,
                };
                assert_eq!(status, answer, "{case}");
            }
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// A backend that forwards no `proofMechanism` (an older one, or
    /// createJazz for an Ed25519 proof) is read as Ed25519: the stage still
    /// applies; one naming the composite is admitted.
    #[test]
    fn an_absent_proof_mechanism_is_ed25519() {
        let storage = emulated();
        let alice = [7u8; 32];
        sign_in(&storage, &alice, false, ClassicalKeys::Accept).unwrap();
        publish(&storage, &publish_body(&alice), ClassicalKeys::Accept).unwrap();
        let identity =
            serde_json::json!({ "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject(&alice) });
        set(&storage, ClassicalKeys::UnpublishedOnly);
        let serve = |route, body: serde_json::Value| serve(&storage, route, body);
        for route in [AccountRoute::Resolve, AccountRoute::FoundDeviceAccount] {
            let refused = serve(route, serde_json::json!({ "identity": identity }));
            assert_eq!(refused.status, 426, "{route:?}");
            assert_eq!(
                refused.body,
                RouteBody::Json(r#"{"error":"post_quantum_required"}"#.to_owned())
            );
            let named = serve(
                route,
                serde_json::json!({ "identity": identity, "proofMechanism": "ed25519" }),
            );
            assert_eq!(named.status, 426, "{route:?}");
            let composite = serve(
                route,
                serde_json::json!({
                    "identity": identity,
                    "proofMechanism": "jazz.sign.mldsa65-ed25519/1",
                }),
            );
            assert_eq!(composite.status, 200, "{route:?}: {composite:?}");
        }
    }

    /// A setting this build doesn't know (written by a newer one) refuses an
    /// Ed25519-only sign-in as unavailable, never as "accept"; a composite
    /// one, which no setting refuses, still gets in.
    #[test]
    fn an_unknown_stored_setting_refuses_rather_than_accepts() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let alice = [8u8; 32];
            sign_in(&storage, &alice, false, ClassicalKeys::Accept).unwrap();
            publish(&storage, &publish_body(&alice), ClassicalKeys::Accept).unwrap();
            jazz::db::block_on(async {
                storage
                    .prepare(
                        "UPDATE _jazz_host_device_account_settings SET value = 'sometimes' \
                         WHERE name = 'classical-keys'",
                        true,
                    )?
                    .execute([])
                    .await
            })
            .unwrap();

            let token = mint_jazz_self_signed_token_at(
                &alice,
                DEVICE_ACCOUNT_ISSUER,
                &app().to_string(),
                3600,
                NOW,
            )
            .unwrap();
            let socket = jazz::db::block_on(admit_guest(
                &storage,
                &token,
                peer(&alice),
                None,
                None,
                app(),
                NOW,
                &|| false,
            ));
            assert!(
                matches!(socket, Err(GuestRefusal::Registry(_))),
                "{name}: socket: {socket:?}"
            );
            let identity =
                serde_json::json!({ "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject(&alice) });
            let forwarded = serve(
                &storage,
                AccountRoute::Resolve,
                serde_json::json!({ "identity": identity }),
            );
            assert_eq!(forwarded.status, 503, "{name}: forwarded: {forwarded:?}");
            let composite = serve(
                &storage,
                AccountRoute::Resolve,
                serde_json::json!({
                    "identity": identity,
                    "proofMechanism": "jazz.sign.mldsa65-ed25519/1",
                }),
            );
            assert_eq!(composite.status, 200, "{name}: composite: {composite:?}");
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// A backend's setting only raises the stage: one starting with a less
    /// strict value (a stale deploy) leaves the stricter stage in force, and
    /// the answer says which. Lowering takes `allowLowering`. A stored value
    /// this build doesn't know is never overwritten by a plain setting.
    #[test]
    fn a_setting_only_raises_the_stage_unless_lowering_is_allowed() {
        fn settings(
            storage: &Storage<impl SqlConnection + Send>,
            body: serde_json::Value,
        ) -> serde_json::Value {
            let reply = serve(storage, AccountRoute::DeviceAccountSettings, body);
            assert_eq!(reply.status, 200, "{reply:?}");
            let accounts::RouteBody::Json(text) = reply.body else {
                panic!("not json: {reply:?}");
            };
            serde_json::from_str(&text).unwrap()
        }
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let stage = |body| settings(&storage, body)["classicalKeys"].clone();
            for (from, to) in [(0, 1), (0, 2), (1, 2)] {
                let (from, to) = (STAGES[from].as_str(), STAGES[to].as_str());
                stage(serde_json::json!({ "classicalKeys": from, "allowLowering": true }));
                assert_eq!(
                    stage(serde_json::json!({ "classicalKeys": to })),
                    to,
                    "{name}: {from} -> {to}"
                );
                assert_eq!(
                    stage(serde_json::json!({ "classicalKeys": from })),
                    to,
                    "{name}: {to} kept against {from}"
                );
                assert_eq!(
                    stage(serde_json::json!({ "classicalKeys": from, "allowLowering": true })),
                    from,
                    "{name}: {to} lowered to {from}"
                );
            }
            jazz::db::block_on(async {
                storage
                    .prepare(
                        "UPDATE _jazz_host_device_account_settings SET value = 'sometimes' \
                         WHERE name = 'classical-keys'",
                        true,
                    )?
                    .execute([])
                    .await
            })
            .unwrap();
            let kept = serve(
                &storage,
                AccountRoute::DeviceAccountSettings,
                serde_json::json!({ "classicalKeys": "refuse" }),
            );
            assert_eq!(kept.status, 503, "{name}: unknown kept: {kept:?}");
            assert_eq!(
                stage(serde_json::json!({ "classicalKeys": "refuse", "allowLowering": true })),
                "refuse",
                "{name}: an explicit setting replaces an unknown value"
            );
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// Every forwarded account route stages a device account's proof: under
    /// `refuse`, an Ed25519-only `login-or-register`, `found-local-first` and
    /// `link` (its `from`) are 426, and the same with a composite proof gets
    /// past the stage (to the route's own answer; the composite
    /// `found-local-first` founds the account `link` then links).
    #[test]
    fn each_forwarded_route_stages_a_device_account_proof() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let alice = [22u8; 32];
            publish(&storage, &publish_body(&alice), ClassicalKeys::Accept).unwrap();
            set(&storage, ClassicalKeys::Refuse);
            let device =
                serde_json::json!({ "issuer": DEVICE_ACCOUNT_ISSUER, "subject": subject(&alice) });
            let user = serde_json::json!({ "issuer": "https://idp.example", "subject": "alice" });
            let composite = || serde_json::json!("jazz.sign.mldsa65-ed25519/1");
            for (route, mut body, past_stage) in [
                (
                    AccountRoute::LoginOrRegister,
                    serde_json::json!({ "identity": device }),
                    400,
                ),
                (
                    AccountRoute::FoundDeviceAccount,
                    serde_json::json!({ "identity": device }),
                    200,
                ),
                (
                    AccountRoute::Link,
                    serde_json::json!({ "from": device, "to": user }),
                    200,
                ),
            ] {
                let ed25519 = serve(&storage, route, body.clone());
                assert_eq!(ed25519.status, 426, "{name} {route:?} Ed25519: {ed25519:?}");
                body["proofMechanism"] = composite();
                let staged = serve(&storage, route, body);
                assert_eq!(
                    staged.status, past_stage,
                    "{name} {route:?} composite: {staged:?}"
                );
            }
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// Two publishes of different keys that both read "no key yet" (a race
    /// between two devices of one secret can't produce this, but a forged
    /// second key can): the second insert stores nothing and is a conflict,
    /// not a storage failure, and the first key stays.
    #[test]
    fn a_racing_second_key_is_a_conflict_not_a_failure() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let alice = [25u8; 32];
            let first = identity::verify_device_account_key_publish_at(
                &publish_body(&alice),
                *app().uuid(),
                NOW,
            )
            .unwrap();
            let other = identity::verify_device_account_key_publish_at(
                &sign_device_account_key_publish_with_ml_dsa_seed(
                    &alice,
                    &[26u8; 32],
                    &app().to_string(),
                    NOW,
                )
                .unwrap(),
                *app().uuid(),
                NOW,
            )
            .unwrap();
            let insert = |verified| jazz::db::block_on(insert_key(&storage, verified)).unwrap();
            assert!(insert(&first), "{name}: first");
            assert!(!insert(&other), "{name}: the second key stores nothing");
            let stored = jazz::db::block_on(published_key(&storage, &first.subject))
                .unwrap()
                .and_then(|key| key.bytes());
            assert_eq!(stored, Some(first.public_key.clone()), "{name}");
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// `apply_publish` itself, raced: another publish stores a different key
    /// for the identity after this one read "no key" and before it inserts
    /// (a trigger plays the other writer). The publish answers a conflict,
    /// never success, and the other key stays.
    #[test]
    fn a_publish_raced_by_another_key_answers_a_conflict() {
        let storage = native();
        let alice = [29u8; 32];
        let mine = publish_body(&alice);
        let theirs = sign_device_account_key_publish_with_ml_dsa_seed(
            &alice,
            &[30u8; 32],
            &app().to_string(),
            NOW,
        )
        .unwrap();
        let hex = |key: &str| {
            use base64::Engine as _;
            base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(key)
                .unwrap()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        jazz::db::block_on(storage.execute_batch(&format!(
            "CREATE TEMP TRIGGER race BEFORE INSERT ON _jazz_host_device_account_keys \
             WHEN NEW.public_key = X'{mine}' BEGIN \
             INSERT OR IGNORE INTO _jazz_host_device_account_keys \
             (subject, mechanism, version, public_key) \
             VALUES (NEW.subject, NEW.mechanism, NEW.version, X'{theirs}'); END;",
            mine = hex(&mine.public_key),
            theirs = hex(&theirs.public_key),
        )))
        .unwrap();
        let verified =
            identity::verify_device_account_key_publish_at(&mine, *app().uuid(), NOW).unwrap();
        let outcome = jazz::db::block_on(super::publish(&storage, &verified)).unwrap();
        assert!(matches!(outcome, PublishOutcome::Conflict), "{outcome:?}");
        let stored = jazz::db::block_on(published_key(&storage, &verified.subject))
            .unwrap()
            .and_then(|key| key.bytes());
        assert_ne!(
            stored,
            Some(verified.public_key.clone()),
            "the other key stays"
        );
    }

    /// The publish route refuses a publish for another app, and a key that
    /// splices another ML-DSA-65 half beside the account's Ed25519 half
    /// (under the account's own signature): 400, and nothing is stored.
    #[test]
    fn the_publish_route_checks_the_app_and_the_signature() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            use base64::Engine as _;
            let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
            let alice = [27u8; 32];
            let honest = publish_body(&alice);
            let foreign = sign_device_account_key_publish(
                &alice,
                "0b9a5c1e-3f0e-4e6c-8a37-2d1f5b7c9e01",
                NOW,
            )
            .unwrap();
            let mut spliced = identity::derive_composite_public_key(&[28u8; 32]);
            let own = b64.decode(&honest.public_key).unwrap();
            let ed_half = own.len() - 32;
            spliced[ed_half..].copy_from_slice(&own[ed_half..]);
            let spliced = DeviceAccountKeyPublish {
                public_key: b64.encode(&spliced),
                ..honest.clone()
            };
            for (case, body) in [("another app", foreign), ("spliced key", spliced)] {
                let reply = serve(
                    &storage,
                    AccountRoute::PublishDeviceAccountKey,
                    serde_json::to_value(body).unwrap(),
                );
                assert_eq!(reply.status, 400, "{name} {case}: {reply:?}");
                assert_eq!(
                    reply.body,
                    RouteBody::Json(r#"{"error":"invalid_device_account_key_publish"}"#.to_owned()),
                    "{name} {case}"
                );
            }
            let stored = jazz::db::block_on(published_key(&storage, &subject(&alice))).unwrap();
            assert!(stored.is_none(), "{name}: nothing was stored");
        }
        check("native", native());
        check("durable object emulation", emulated());
    }

    /// A Durable Object admits a guest with `admit_guest` behind
    /// `admit_by_core_secret` and maps the refusal with
    /// `CoreSecretRefusal::from`. Under `refuse`, an Ed25519-only guest is
    /// told `PostQuantumRequired` (tag 6) on either access, and a composite
    /// guest of a published account gets in.
    #[test]
    fn a_durable_object_tells_an_ed25519_guest_tag_6_under_refuse() {
        use crate::portable::admission::{
            CoreSecretRefusal, UpgradeCredential, admit_by_core_secret,
        };
        use jazz::wire::WireErrorReason;
        const SECRET: &str = "s3cr3t-0123456789-0123456789-0123456789";
        let storage = emulated();
        let alice = [21u8; 32];
        publish(&storage, &publish_body(&alice), ClassicalKeys::Accept).unwrap();
        set(&storage, ClassicalKeys::Refuse);
        let audience = app().to_string();
        let admit = |token: &str, access: Option<&'static str>| {
            let prelude = serde_json::from_value(serde_json::json!({
                "peer_identity": peer(&alice).canonical(),
                "auth": { "jwt_token": token },
            }))
            .unwrap();
            let upgrade = UpgradeCredential {
                credential: SECRET,
                access,
            };
            admit_by_core_secret(
                &prelude,
                Some(upgrade),
                SECRET,
                NOW * 1000,
                &mut |token, peer, audience, founding| {
                    jazz::db::block_on(admit_guest(
                        &storage,
                        token,
                        peer,
                        audience,
                        founding,
                        app(),
                        NOW,
                        &|| false,
                    ))
                    .map_err(CoreSecretRefusal::from)
                },
            )
        };
        let ed25519 =
            mint_jazz_self_signed_token_at(&alice, DEVICE_ACCOUNT_ISSUER, &audience, 3600, NOW)
                .unwrap();
        let composite = mint_jazz_composite_token_at(&alice, &audience, 3600, NOW).unwrap();
        for access in [None, Some("backend")] {
            let refused = admit(&ed25519, access).unwrap_err().into_wire();
            assert_eq!(
                refused.reason,
                Some(WireErrorReason::PostQuantumRequired),
                "{access:?}: {refused:?}"
            );
            assert!(admit(&composite, access).is_ok(), "{access:?}");
        }
    }

    fn serve(
        storage: &Storage<impl SqlConnection + Send>,
        route: AccountRoute,
        body: serde_json::Value,
    ) -> accounts::RouteReply {
        let mut fresh = uuid::Uuid::new_v4;
        jazz::db::block_on(accounts::serve(
            storage,
            route,
            body.to_string().as_bytes(),
            RouteContext {
                app_id: *app().uuid(),
                now_ms: NOW * 1000,
                fresh_id: &mut fresh,
                encrypts: &|| false,
            },
        ))
        .0
    }

    /// The account commands an app's backend sends about device-account keys,
    /// and the 426 refusal, answer byte for byte as
    /// `fixtures/device-account-admin-commands-v2.json` pins them, on a native
    /// core and a Durable Object's.
    #[test]
    fn admin_command_bodies_match_the_pinned_file() {
        let pinned: serde_json::Value = serde_json::from_str(include_str!(
            "../../fixtures/device-account-admin-commands-v2.json"
        ))
        .unwrap();
        fn check(
            name: &str,
            storage: Storage<impl SqlConnection + Send>,
            cases: &[serde_json::Value],
        ) {
            for case in cases {
                let command = case["command"].as_str().unwrap();
                let route = AccountRoute::from_path(command).unwrap();
                let reply = serve(&storage, route, case["request"].clone());
                let (kind, text) = match reply.body {
                    RouteBody::Json(text) => ("json", text),
                    RouteBody::Text(text) => ("text", text),
                    RouteBody::Empty => ("empty", String::new()),
                };
                let case_name = &case["name"];
                assert_eq!(reply.status, case["status"], "{name}: {case_name}");
                assert_eq!(kind, case["contentType"], "{name}: {case_name}");
                if let Some(body) = case["body"].as_str() {
                    assert_eq!(text, body, "{name}: {case_name}");
                }
            }
        }
        let cases = pinned["cases"].as_array().unwrap();
        check("native", native(), cases);
        check("durable object emulation", emulated(), cases);
    }

    /// The app's backend sets the stage through `device-account-settings`; the
    /// core keeps it with its data, and `{}` reads it back. Only the admin
    /// secret may set it.
    #[test]
    fn the_settings_route_stores_the_stage() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let settings = AccountRoute::DeviceAccountSettings;
            assert_eq!(settings.authority(), accounts::RouteAuthority::Admin);
            let read = serve(&storage, settings, serde_json::json!({}));
            assert_eq!(
                read.body,
                RouteBody::Json(r#"{"classicalKeys":"accept"}"#.to_owned()),
                "{name}: a store with no stage reads as accept"
            );
            let set = serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "refuse" }),
            );
            assert_eq!(set.status, 200, "{name}: {set:?}");
            let counts = serve(
                &storage,
                AccountRoute::DeviceAccountKeys,
                serde_json::json!({}),
            );
            assert_eq!(
                counts.body,
                RouteBody::Json(
                    r#"{"total":0,"published":0,"unpublished":0,"classicalKeys":"refuse"}"#
                        .to_owned()
                ),
                "{name}"
            );
            let unknown = serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "sometimes" }),
            );
            assert_eq!(unknown.status, 422, "{name}");
            assert_eq!(
                jazz::db::block_on(classical_keys(&storage)).unwrap(),
                ClassicalKeys::Refuse,
                "{name}: kept"
            );
        }
        check("native", native());
        check("durable object emulation", emulated());
    }
}
