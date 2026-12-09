//! The app's encryption setting `encryption.classicalKeys`: the stage the
//! core stores and tells clients ([`EncryptionStage`]), and the device key
//! counts its backend reads. Encoding `encryption-settings-v1` (rows of
//! `_jazz_host_device_account_settings`), described in
//! `dev/proofs/server-host-tables.md` and pinned by
//! `fixtures/server-encryption-settings-v1/`.

use jazz::db::Db;
use jazz::protocol::{EarlierEncryptionStage, EncryptionStage, EncryptionStages};
use jazz::storage::{SqlConnection, Storage};

use super::accounts::{RegistryError, storage_error, unavailable};
pub use super::device_account_keys::ClassicalKeys;

const STAGE_SETTING: &str = "encryption.classical-keys";
const UNPUBLISHED_FROM_SETTING: &str = "encryption.unpublished-from";
const REFUSE_FROM_SETTING: &str = "encryption.refuse-from";
const EARLIER_SETTING: &str = "encryption.earlier";
/// Present once an encrypting app's core opened, or ticked, with its E2EE
/// tables empty and no stage stored: its first E2EE row is to lock in
/// [`NEW_APP_STAGE`] ([`mark_provisional`]). Not a stage: [`read`] ignores
/// it.
const PROVISIONAL_SETTING: &str = "encryption.provisional";

/// The `(mechanism, version)` device commitments in `__e2ee_commitments`
/// that make a device published (E2EE_PROTOCOL.md §2.13).
const PUBLISHED_WRAP: (&str, i64) = ("jazz.wrap.hpke-xwing", 1);
const PUBLISHED_SIGN: (&str, i64) = ("jazz.sign.mldsa65-ed25519", 1);

/// The stored setting and its cuts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EncryptionSettings {
    pub classical_keys: ClassicalKeys,
    /// Where `unpublished-only` began; `None` when not stored.
    pub unpublished_from: Option<u64>,
    /// Where `refuse` began; `None` when not stored.
    pub refuse_from: Option<u64>,
    /// The stricter stages the setting was lowered from, oldest first, each
    /// with its cuts and the position through which it held; rows accepted
    /// then keep its rules (E2EE §2.13).
    pub earlier: Vec<EarlierEncryptionStage>,
}

impl EncryptionSettings {
    /// The stage in force and the stages it was lowered from, as clients
    /// are told them ([`Self::stage`], [`Self::earlier`]).
    pub fn stages(&self) -> EncryptionStages {
        EncryptionStages {
            current: self.stage(),
            earlier: self.earlier.clone(),
        }
    }

    /// The stage in force; a cut the store lacks is [`u64::MAX`] (no
    /// recorded history judged).
    pub fn stage(&self) -> EncryptionStage {
        let unpublished_from = self.unpublished_from.unwrap_or(u64::MAX);
        match self.classical_keys {
            ClassicalKeys::Accept => EncryptionStage::Accept,
            ClassicalKeys::UnpublishedOnly => EncryptionStage::UnpublishedOnly {
                from: unpublished_from,
            },
            ClassicalKeys::Refuse => EncryptionStage::Refuse {
                unpublished_from,
                from: self.refuse_from.unwrap_or(u64::MAX),
            },
        }
    }

    /// The settings once the backend sets `next` at the core's accepted
    /// position `now`: a stricter stage records `now` as its cut, the stage
    /// in force keeps its cuts, `unpublished-only` after `refuse` drops the
    /// refusal cut, and `accept` keeps every cut, which then only says that
    /// a stricter stage was in force ([`Self::refuses_older_clients`]). A
    /// looser stage closes the one in force: it joins [`Self::earlier`]
    /// with its cuts, holding through `now`, so rows accepted under it keep
    /// its rules.
    pub fn switched(self, next: ClassicalKeys, now: u64) -> Self {
        use ClassicalKeys::{Accept, Refuse, UnpublishedOnly};
        let (unpublished_from, refuse_from) = match (self.classical_keys, next) {
            (_, Accept) => (self.unpublished_from, self.refuse_from),
            (UnpublishedOnly | Refuse, UnpublishedOnly) => (self.unpublished_from, None),
            (Accept, UnpublishedOnly) => (Some(now), None),
            (Refuse, Refuse) => (self.unpublished_from, self.refuse_from),
            (UnpublishedOnly, Refuse) => (self.unpublished_from, Some(now)),
            (Accept, Refuse) => (Some(now), Some(now)),
        };
        let closed = self.stage();
        let mut earlier = self.earlier;
        // A stage lowered at the position its predecessor was lowered at
        // held for no row: the rows through it keep the earlier entry's.
        if next < self.classical_keys && earlier.last().is_none_or(|last| last.through < now) {
            earlier.push(EarlierEncryptionStage {
                stage: closed,
                through: now,
            });
        }
        Self {
            classical_keys: next,
            unpublished_from,
            refuse_from,
            earlier,
        }
    }
}

impl EncryptionSettings {
    /// Whether the core refuses sync from clients whose link cannot read
    /// the stage (E2EE §2.13 "Older clients"): under a stricter stage, and
    /// under `accept` once one was ever stored (a cut is kept), since
    /// accounts may then hold `rotate-keys` successors and composite
    /// signatures that those clients cannot follow.
    pub fn refuses_older_clients(&self) -> bool {
        self.classical_keys != ClassicalKeys::Accept
            || self.unpublished_from.is_some()
            || self.refuse_from.is_some()
    }
}

/// `encryption-key-counts`, the shape of `device-account-keys`: `total` is the
/// devices with a `__e2ee_device_keys` row, `published` those of them with
/// both post-quantum device commitments. Rows are counted, never verified.
pub type EncryptionKeyCounts = super::device_account_keys::KeyCounts;

/// The stored settings; none stored (or no settings table yet) is `accept`,
/// and a stage this build doesn't know reads as `refuse` (fail closed).
pub async fn read(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<EncryptionSettings, jazz::db::Error> {
    Ok(read_stored(storage).await?.unwrap_or_default())
}

/// [`read`], or `None` when no stage was ever stored, set or decided
/// ([`decide`]).
async fn read_stored(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<Option<EncryptionSettings>, jazz::db::Error> {
    let rows = async {
        let mut exists = storage.prepare(
            "SELECT count(*) > 0 FROM sqlite_master \
             WHERE type = 'table' AND name = '_jazz_host_device_account_settings'",
            true,
        )?;
        if !exists.query_row([], |row| row.get::<_, bool>(0)).await? {
            return Ok(Vec::new());
        }
        let mut statement = storage.prepare(
            "SELECT name, value FROM _jazz_host_device_account_settings \
             WHERE name IN (?1, ?2, ?3, ?4)",
            true,
        )?;
        let mut rows = statement
            .query([
                STAGE_SETTING,
                UNPUBLISHED_FROM_SETTING,
                REFUSE_FROM_SETTING,
                EARLIER_SETTING,
            ])
            .await?;
        let mut found = Vec::new();
        while let Some(row) = rows.next().await? {
            found.push((row.get::<_, String>(0)?, row.get::<_, String>(1)?));
        }
        Ok::<_, jazz::storage::SqlError>(found)
    }
    .await
    .map_err(storage_error)?;
    let mut settings = EncryptionSettings::default();
    let mut stored = false;
    let mut unreadable = false;
    for (name, value) in rows {
        let cut = || Some(value.parse().unwrap_or(u64::MAX));
        match name.as_str() {
            STAGE_SETTING => {
                stored = true;
                settings.classical_keys = value.parse().unwrap_or(ClassicalKeys::Refuse);
            }
            UNPUBLISHED_FROM_SETTING => settings.unpublished_from = cut(),
            REFUSE_FROM_SETTING => settings.refuse_from = cut(),
            EARLIER_SETTING => match parse_earlier(&value) {
                Some(earlier) => settings.earlier = earlier,
                None => unreadable = true,
            },
            _ => {}
        }
    }
    // A history this build cannot read fails closed as an unknown stage
    // does: `refuse`, judging no history it has no cut for.
    if unreadable {
        settings = EncryptionSettings {
            classical_keys: ClassicalKeys::Refuse,
            ..EncryptionSettings::default()
        };
    }
    Ok(stored.then_some(settings))
}

/// The `encryption.earlier` row's value: each lowered stage as
/// `<stage>@<through>`, oldest first, joined by `;`, where `<stage>` is
/// `accept`, `unpublished-only:<from>` or
/// `refuse:<unpublished_from>:<from>`, every position a decimal `u64`.
fn format_earlier(earlier: &[EarlierEncryptionStage]) -> String {
    earlier
        .iter()
        .map(|earlier| {
            let stage = match earlier.stage {
                EncryptionStage::Accept => "accept".to_owned(),
                EncryptionStage::UnpublishedOnly { from } => format!("unpublished-only:{from}"),
                EncryptionStage::Refuse {
                    unpublished_from,
                    from,
                } => format!("refuse:{unpublished_from}:{from}"),
            };
            format!("{stage}@{}", earlier.through)
        })
        .collect::<Vec<_>>()
        .join(";")
}

/// [`format_earlier`]'s value read back; `None` when any of it is not
/// one this build writes.
fn parse_earlier(value: &str) -> Option<Vec<EarlierEncryptionStage>> {
    if value.is_empty() {
        return Some(Vec::new());
    }
    value
        .split(';')
        .map(|entry| {
            let (stage, through) = entry.split_once('@')?;
            let mut parts = stage.split(':');
            let name = parts.next()?;
            let mut position = || parts.next()?.parse::<u64>().ok();
            let stage = match name {
                "accept" => EncryptionStage::Accept,
                "unpublished-only" => EncryptionStage::UnpublishedOnly { from: position()? },
                "refuse" => EncryptionStage::Refuse {
                    unpublished_from: position()?,
                    from: position()?,
                },
                _ => return None,
            };
            if parts.next().is_some() {
                return None;
            }
            Some(EarlierEncryptionStage {
                stage,
                through: through.parse().ok()?,
            })
        })
        .collect()
}

/// [`read`], as the registry's routes answer it.
pub async fn encryption_settings(
    storage: &Storage<impl SqlConnection + Send>,
) -> Result<EncryptionSettings, RegistryError> {
    read(storage).await.map_err(unavailable)
}

/// Inside the caller's transaction, with the registry's tables made: set
/// the stage to `next` at the core's accepted position `now`
/// ([`EncryptionSettings::switched`]); the settings now in force. Unless
/// `allow_lowering`, a `next` less strict than the stored stage (`accept` <
/// `unpublished-only` < `refuse`; a stored value this build doesn't know
/// reads as `refuse`) changes nothing, so a backend starting with an older
/// setting (a stale deploy, a preview) can't quietly lower it. Read and
/// written in the one transaction, so no other write lands between.
pub(crate) async fn store(
    storage: &Storage<impl SqlConnection + Send>,
    next: ClassicalKeys,
    now: u64,
    allow_lowering: bool,
) -> Result<EncryptionSettings, jazz::db::Error> {
    let current = read(storage).await?;
    if !allow_lowering && next < current.classical_keys {
        return Ok(current);
    }
    let settings = current.switched(next, now);
    async {
        let mut put = storage.prepare(
            "INSERT INTO _jazz_host_device_account_settings (name, value) VALUES (?1, ?2) \
             ON CONFLICT (name) DO UPDATE SET value = excluded.value",
            true,
        )?;
        let mut delete = storage.prepare(
            "DELETE FROM _jazz_host_device_account_settings WHERE name = ?1",
            true,
        )?;
        put.execute([STAGE_SETTING, settings.classical_keys.as_str()])
            .await?;
        for (name, cut) in [
            (UNPUBLISHED_FROM_SETTING, settings.unpublished_from),
            (REFUSE_FROM_SETTING, settings.refuse_from),
        ] {
            match cut {
                Some(cut) => put.execute([name, cut.to_string().as_str()]).await?,
                None => delete.execute([name]).await?,
            };
        }
        if settings.earlier.is_empty() {
            delete.execute([EARLIER_SETTING]).await?;
        } else {
            put.execute([EARLIER_SETTING, format_earlier(&settings.earlier).as_str()])
                .await?;
        }
        Ok::<_, jazz::storage::SqlError>(())
    }
    .await
    .map_err(storage_error)?;
    Ok(settings)
}

/// The stage an encrypting app's core locks in at its first E2EE row
/// ([`lock_at_first_row`]) when none is stored by then.
pub const NEW_APP_STAGE: ClassicalKeys = ClassicalKeys::Refuse;

/// When an app's core opens, with no stage stored, set or decided (E2EE
/// §2.13 "Default stage"), as `device_account_keys::decide` does for the
/// device-account stage: store `configured` (the stage the app's backend
/// opened its in-process core with, whether or not the app encrypts);
/// else, for an app with Jazz's E2EE system tables that hold a row (an
/// existing app, upgraded), store `accept`, so it refuses no one it served
/// before; else store nothing. A new app's stage is locked in at its first
/// E2EE row instead ([`lock_at_first_row`]), so a backend's setting sent
/// before the first user's account wins, and an open by a preview, a CLI
/// deploy or a restart locks nothing in. Until then the stage is
/// provisional: `accept`, with no cuts, refusing no older client.
///
/// The settings stored now or before, or `None` while provisional. Re-read
/// inside the write, so a stage stored meanwhile wins.
pub fn decide<C: SqlConnection + Send>(
    db: &Db<C>,
    configured: Option<ClassicalKeys>,
) -> Result<Option<EncryptionSettings>, jazz::db::Error> {
    use jazz::tools::deployment::artifact::system_tables::MEMBERS;
    if let Some(settings) = stored(db)? {
        return Ok(Some(settings));
    }
    let next = match configured {
        Some(stage) => stage,
        None if !db.admits_table(MEMBERS) => return Ok(None),
        // Rows written while provisional, whose lock was not stored (the
        // core stopped, or the write failed, between the tick that
        // accepted the first row and the lock): lock now.
        None if holds_e2ee_rows(db)? && marked_provisional(db)? => NEW_APP_STAGE,
        None if holds_e2ee_rows(db)? => ClassicalKeys::Accept,
        None => {
            mark_provisional(db)?;
            return Ok(None);
        }
    };
    store_unless_stored(db, next, "jazz_encryption_settings_decide").map(Some)
}

/// Mark an encrypting app's stage provisional, durably, before any E2EE
/// row can be accepted: so a core that stops between the tick that accepts
/// the first row and the lock ([`lock_at_first_row`]) still locks
/// [`NEW_APP_STAGE`] when it reopens ([`decide`]), where a store holding
/// rows and no marker is an existing app, upgraded, and stores `accept`.
/// Writes the marker only while no stage is stored and the E2EE tables are
/// empty; it is never removed (a stage stored wins over it).
///
/// Whether the app has the E2EE tables (the marker is written, or was not
/// needed); `false` for an app without them, to check after deployments.
pub fn mark_provisional<C: SqlConnection + Send>(db: &Db<C>) -> Result<bool, jazz::db::Error> {
    use jazz::tools::deployment::artifact::system_tables::MEMBERS;
    if !db.admits_table(MEMBERS) {
        return Ok(false);
    }
    let holds_rows = holds_e2ee_rows(db)?;
    jazz::db::block_on(
        db.host_write("jazz_encryption_settings_mark", async |conn| {
            conn.execute_batch(super::device_account_keys::CREATE)
                .await
                .map_err(storage_error)?;
            if holds_rows || read_stored(conn).await?.is_some() {
                return Ok(());
            }
            let mut statement = conn
                .prepare(
                    "INSERT INTO _jazz_host_device_account_settings (name, value) \
                     VALUES (?1, ?2) ON CONFLICT (name) DO NOTHING",
                    true,
                )
                .map_err(storage_error)?;
            statement
                .execute([PROVISIONAL_SETTING, NEW_APP_STAGE.as_str()])
                .await
                .map(|_| ())
                .map_err(storage_error)
        }),
    )?;
    Ok(true)
}

/// Whether the store holds the provisional marker ([`mark_provisional`]).
fn marked_provisional<C: SqlConnection + Send>(db: &Db<C>) -> Result<bool, jazz::db::Error> {
    jazz::db::block_on(
        db.host_write("jazz_encryption_settings_marked", async |conn| {
            let marked = async {
                let mut exists = conn.prepare(
                    "SELECT count(*) > 0 FROM sqlite_master \
                     WHERE type = 'table' AND name = '_jazz_host_device_account_settings'",
                    true,
                )?;
                if !exists.query_row([], |row| row.get::<_, bool>(0)).await? {
                    return Ok(false);
                }
                let mut statement = conn.prepare(
                    "SELECT count(*) > 0 FROM _jazz_host_device_account_settings \
                     WHERE name = ?1",
                    true,
                )?;
                statement
                    .query_row([PROVISIONAL_SETTING], |row| row.get::<_, bool>(0))
                    .await
            }
            .await;
            marked.map_err(storage_error)
        }),
    )
}

/// A provisional stage locked in once the app holds an E2EE row: the first
/// user's account (E2EE §2.13 "Default stage"), as a device-account
/// founding locks in the device-account stage. Stores [`NEW_APP_STAGE`]
/// as a backend's setting would at the core's accepted position then, so
/// its cuts follow every row accepted while provisional (the first account
/// among them), which keep the `accept` rules they were written under; a
/// new app is post-quantum from there. A runtime calls it after a tick
/// that accepted rows, while no stage is stored.
///
/// The settings now stored (these, or a stage stored meanwhile), or
/// `None` while the app holds no E2EE row (or has no E2EE tables).
pub fn lock_at_first_row<C: SqlConnection + Send>(
    db: &Db<C>,
) -> Result<Option<EncryptionSettings>, jazz::db::Error> {
    use jazz::tools::deployment::artifact::system_tables::MEMBERS;
    // An app without the tables pays no read per write.
    if !db.admits_table(MEMBERS) {
        return Ok(None);
    }
    if let Some(settings) = stored(db)? {
        return Ok(Some(settings));
    }
    if !holds_e2ee_rows(db)? {
        return Ok(None);
    }
    store_unless_stored(db, NEW_APP_STAGE, "jazz_encryption_settings_lock").map(Some)
}

/// The stored settings, or `None` when no stage is stored.
fn stored<C: SqlConnection + Send>(
    db: &Db<C>,
) -> Result<Option<EncryptionSettings>, jazz::db::Error> {
    jazz::db::block_on(
        db.host_write("jazz_encryption_settings_read", async |conn| {
            read_stored(conn).await
        }),
    )
}

/// Store `next` at the core's accepted position, as a backend's setting,
/// unless a stage is stored by then; the settings stored either way.
fn store_unless_stored<C: SqlConnection + Send>(
    db: &Db<C>,
    next: ClassicalKeys,
    scope: &'static str,
) -> Result<EncryptionSettings, jazz::db::Error> {
    let now = db.accepted_through();
    jazz::db::block_on(db.host_write(scope, async |conn| {
        conn.execute_batch(super::device_account_keys::CREATE)
            .await
            .map_err(storage_error)?;
        match read_stored(conn).await? {
            Some(settings) => Ok(settings),
            None => store(conn, next, now, false).await,
        }
    }))
}

/// Whether any of Jazz's E2EE system tables an admitted version names holds
/// a live row: of any admitted version, since a running core's own schema
/// stays at its first while deployments admit the E2EE tables.
fn holds_e2ee_rows<C: SqlConnection + Send>(db: &Db<C>) -> Result<bool, jazz::db::Error> {
    use jazz::tools::deployment::artifact::system_tables::{
        MERGE_RESOLUTIONS, e2ee_system_tables_v1,
    };
    let tables = e2ee_system_tables_v1();
    for table in tables
        .keys()
        .map(|name| name.as_str())
        .chain([MERGE_RESOLUTIONS])
    {
        if jazz::db::block_on(db.holds_live_rows(table))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The `(total, published)` of [`EncryptionKeyCounts`] over `db`'s current
/// rows; an app without the E2EE tables has none.
pub fn device_key_counts<C: SqlConnection + Send>(
    db: &Db<C>,
) -> Result<(u64, u64), jazz::db::Error> {
    use jazz::query::{Query, col, eq, lit};
    use jazz::records::Value;
    use jazz::tools::deployment::artifact::system_tables::{COMMITMENTS, DEVICE_KEYS};
    use std::collections::BTreeSet;

    if !db.admits_table(DEVICE_KEYS) {
        return Ok((0, 0));
    }
    let local = jazz::db::ReadOpts {
        tier: jazz::db::ReadTier::LocalOnly,
        ..Default::default()
    };
    let uuid = |row: &jazz::db::CurrentRow, column: &str| match row.cell(column) {
        Some(Value::Uuid(id)) => Some(id),
        _ => None,
    };
    let query = db.prepare_query(&Query::from(DEVICE_KEYS))?;
    let devices: BTreeSet<uuid::Uuid> = jazz::db::block_on(db.all(&query, local.clone()))?
        .iter()
        .filter_map(|row| uuid(row, "deviceId"))
        .collect();
    if devices.is_empty() || !db.admits_table(COMMITMENTS) {
        return Ok((devices.len() as u64, 0));
    }
    let query = db.prepare_query(&Query::from(COMMITMENTS).filter(eq(
        col("subjectKind"),
        lit(Value::String("device".to_owned())),
    )))?;
    let mut wraps = BTreeSet::new();
    let mut signs = BTreeSet::new();
    for row in jazz::db::block_on(db.all(&query, local))? {
        let version = match row.cell("version") {
            Some(Value::I64(version)) => version,
            Some(Value::I32(version)) => i64::from(version),
            _ => continue,
        };
        let (Some(subject), Some(Value::String(mechanism))) =
            (uuid(&row, "subjectId"), row.cell("mechanism"))
        else {
            continue;
        };
        if (mechanism.as_str(), version) == PUBLISHED_WRAP {
            wraps.insert(subject);
        } else if (mechanism.as_str(), version) == PUBLISHED_SIGN {
            signs.insert(subject);
        }
    }
    let published = devices
        .iter()
        .filter(|device| wraps.contains(*device) && signs.contains(*device))
        .count();
    Ok((devices.len() as u64, published as u64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::accounts::{
        self, AccountRoute, EncryptionCore, RouteBody, RouteContext, RouteReply,
    };
    use ClassicalKeys::{Accept, Refuse, UnpublishedOnly};
    use std::cell::Cell;

    /// A core at a position the test moves, with fixed device counts,
    /// recording the stage it was told and whether it refuses older
    /// clients.
    struct Core {
        at: Cell<u64>,
        told: Cell<Option<EncryptionStage>>,
        refuses_older: Cell<bool>,
    }

    impl EncryptionCore for Core {
        fn accepted_through(&self) -> Result<u64, RegistryError> {
            Ok(self.at.get())
        }
        fn device_key_counts(&self) -> Result<(u64, u64), RegistryError> {
            Ok((3, 1))
        }
        fn tell(&self, settings: EncryptionSettings) {
            self.told.set(Some(settings.stage()));
            self.refuses_older.set(settings.refuses_older_clients());
        }
    }

    fn opened<C: SqlConnection + Send>(storage: Storage<C>) -> Storage<C> {
        jazz::db::block_on(accounts::open(&storage)).unwrap();
        storage
    }

    fn serve(
        storage: &Storage<impl SqlConnection + Send>,
        route: AccountRoute,
        body: serde_json::Value,
        core: &dyn EncryptionCore,
    ) -> RouteReply {
        jazz::db::block_on(accounts::serve_with_core(
            storage,
            route,
            body.to_string().as_bytes(),
            RouteContext {
                app_id: uuid::Uuid::nil(),
                now_ms: 0,
                fresh_id: &mut uuid::Uuid::new_v4,
                encrypts: &|| true,
            },
            core,
        ))
        .0
    }

    fn json(text: &str) -> RouteBody {
        RouteBody::Json(text.to_owned())
    }

    fn stored(storage: &Storage<impl SqlConnection + Send>) -> EncryptionSettings {
        jazz::db::block_on(read(storage)).unwrap()
    }

    /// The portable routes a Durable Object serves: the setting round-trips
    /// without its cuts, a stricter stage takes the core's position as its
    /// cut and is told to the core's clients, which then refuse older
    /// clients; `accept` after it keeps the cuts and the refusal, the
    /// counts are the core's, and a store with no core cannot set a stage.
    /// On both store owners.
    #[test]
    fn the_portable_routes_store_the_stage_and_tell_the_core() {
        fn check(name: &str, storage: Storage<impl SqlConnection + Send>) {
            let settings = AccountRoute::EncryptionSettings;
            assert_eq!(settings.authority(), accounts::RouteAuthority::Admin);
            assert_eq!(
                AccountRoute::EncryptionKeyCounts.authority(),
                accounts::RouteAuthority::VouchingBackend
            );
            let core = Core {
                at: Cell::new(4),
                told: Cell::new(None),
                refuses_older: Cell::new(false),
            };
            let read = serve(&storage, settings, serde_json::json!({}), &core);
            assert_eq!(read.body, json(r#"{"classicalKeys":"accept"}"#), "{name}");
            assert_eq!(core.told.get(), None, "{name}: a read tells nothing");

            let set = serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "unpublished-only" }),
                &core,
            );
            assert_eq!(
                set.body,
                json(r#"{"classicalKeys":"unpublished-only"}"#),
                "{name}"
            );
            assert_eq!(
                core.told.get(),
                Some(EncryptionStage::UnpublishedOnly { from: 4 }),
                "{name}"
            );
            assert!(core.refuses_older.get(), "{name}");
            core.at.set(9);
            serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "refuse" }),
                &core,
            );
            assert_eq!(
                core.told.get(),
                Some(EncryptionStage::Refuse {
                    unpublished_from: 4,
                    from: 9
                }),
                "{name}"
            );
            assert_eq!(stored(&storage), at(Refuse, Some(4), Some(9)), "{name}");
            // Without allowLowering a looser stage changes nothing: the
            // answer names the stage still in force.
            assert_eq!(
                serve(
                    &storage,
                    settings,
                    serde_json::json!({ "classicalKeys": "accept" }),
                    &core,
                )
                .body,
                json(r#"{"classicalKeys":"refuse"}"#),
                "{name}"
            );
            assert_eq!(stored(&storage), at(Refuse, Some(4), Some(9)), "{name}");
            serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "accept", "allowLowering": true }),
                &core,
            );
            assert_eq!(core.told.get(), Some(EncryptionStage::Accept), "{name}");
            assert_eq!(
                stored(&storage),
                lowered(
                    at(Accept, Some(4), Some(9)),
                    EncryptionStage::Refuse {
                        unpublished_from: 4,
                        from: 9
                    },
                    9
                ),
                "{name}: the cuts kept, and the refusal closed"
            );
            assert!(
                core.refuses_older.get(),
                "{name}: older clients stay refused after a stricter stage"
            );

            let unknown = serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "refuse", "from": 1 }),
                &core,
            );
            assert_eq!(unknown.status, 422, "{name}");
            let counts = serve(
                &storage,
                AccountRoute::EncryptionKeyCounts,
                serde_json::json!({}),
                &core,
            );
            assert_eq!(
                counts.body,
                json(r#"{"total":3,"published":1,"unpublished":2,"classicalKeys":"accept"}"#),
                "{name}"
            );
            let without = serve(
                &storage,
                settings,
                serde_json::json!({ "classicalKeys": "refuse" }),
                &accounts::WithoutCore,
            );
            assert_eq!(without.status, 503, "{name}");
        }
        check("native", opened(Storage::open_in_memory().unwrap()));
        check(
            "durable object emulation",
            opened(Storage::managed_emulation_in_memory().unwrap()),
        );
    }

    /// A stage value this build does not know (a later build wrote it)
    /// fails closed: it reads as `refuse`, judging no history it has no cut
    /// for. A lower-level test: no route can store such a value.
    #[test]
    fn an_unknown_stored_stage_reads_as_refusal() {
        let storage = opened(Storage::open_in_memory().unwrap());
        let put = |name: &str, value: &str| {
            jazz::db::block_on(async {
                let mut statement = storage.prepare(
                    "INSERT INTO _jazz_host_device_account_settings (name, value) VALUES (?1, ?2)",
                    false,
                )?;
                statement.execute([name, value]).await
            })
            .unwrap();
        };
        put("encryption.classical-keys", "sometimes");
        assert_eq!(
            stored(&storage).stage(),
            EncryptionStage::Refuse {
                unpublished_from: u64::MAX,
                from: u64::MAX
            }
        );
        put("encryption.unpublished-from", "12");
        assert_eq!(
            stored(&storage).stage(),
            EncryptionStage::Refuse {
                unpublished_from: 12,
                from: u64::MAX
            }
        );
    }

    fn at(
        classical_keys: ClassicalKeys,
        unpublished: Option<u64>,
        refuse: Option<u64>,
    ) -> EncryptionSettings {
        EncryptionSettings {
            classical_keys,
            unpublished_from: unpublished,
            refuse_from: refuse,
            earlier: Vec::new(),
        }
    }

    /// `settings` lowered from `stage` at `through`.
    fn lowered(
        settings: EncryptionSettings,
        stage: EncryptionStage,
        through: u64,
    ) -> EncryptionSettings {
        EncryptionSettings {
            earlier: vec![EarlierEncryptionStage { stage, through }],
            ..settings
        }
    }

    /// The cut rule on its own, every pair of stages: a lower-level test
    /// because the route tests reach only the transitions they walk through.
    #[test]
    fn each_switch_records_or_keeps_or_drops_its_cuts() {
        let cases = [
            (at(Accept, None, None), Accept, at(Accept, None, None)),
            (
                at(Accept, None, None),
                UnpublishedOnly,
                at(UnpublishedOnly, Some(9), None),
            ),
            (at(Accept, None, None), Refuse, at(Refuse, Some(9), Some(9))),
            (
                at(UnpublishedOnly, Some(3), None),
                Accept,
                lowered(
                    at(Accept, Some(3), None),
                    EncryptionStage::UnpublishedOnly { from: 3 },
                    9,
                ),
            ),
            (
                at(UnpublishedOnly, Some(3), None),
                UnpublishedOnly,
                at(UnpublishedOnly, Some(3), None),
            ),
            (
                at(UnpublishedOnly, Some(3), None),
                Refuse,
                at(Refuse, Some(3), Some(9)),
            ),
            (
                at(Refuse, Some(3), Some(5)),
                Accept,
                lowered(
                    at(Accept, Some(3), Some(5)),
                    EncryptionStage::Refuse {
                        unpublished_from: 3,
                        from: 5,
                    },
                    9,
                ),
            ),
            // `accept` with kept cuts tightens as from `accept`: new cuts.
            (
                at(Accept, Some(3), Some(5)),
                UnpublishedOnly,
                at(UnpublishedOnly, Some(9), None),
            ),
            (
                at(Accept, Some(3), None),
                Refuse,
                at(Refuse, Some(9), Some(9)),
            ),
            (
                at(Refuse, Some(3), Some(5)),
                UnpublishedOnly,
                lowered(
                    at(UnpublishedOnly, Some(3), None),
                    EncryptionStage::Refuse {
                        unpublished_from: 3,
                        from: 5,
                    },
                    9,
                ),
            ),
            (
                at(Refuse, Some(3), Some(5)),
                Refuse,
                at(Refuse, Some(3), Some(5)),
            ),
        ];
        for (before, next, after) in cases {
            assert_eq!(
                before.clone().switched(next, 9),
                after,
                "{before:?} -> {next:?}"
            );
        }
    }

    /// Older clients are refused under a stricter stage and, once one was
    /// stored, under `accept` too; never by a store that only had `accept`.
    #[test]
    fn older_clients_stay_refused_once_a_stricter_stage_was_stored() {
        assert!(!at(Accept, None, None).refuses_older_clients());
        assert!(at(UnpublishedOnly, Some(3), None).refuses_older_clients());
        assert!(at(Refuse, Some(3), Some(5)).refuses_older_clients());
        for stricter in [UnpublishedOnly, Refuse] {
            let loosened = at(Accept, None, None)
                .switched(stricter, 4)
                .switched(Accept, 9);
            assert!(loosened.refuses_older_clients(), "{stricter:?}");
        }
    }

    /// Lowering the stage never re-judges the rows accepted while a stricter
    /// stage was in force (E2EE §2.13: records accepted at or before a cut
    /// keep the rules they were written under), across repeated lowering:
    /// each closed stage holds through the position it was lowered at.
    #[test]
    fn lowering_keeps_the_rules_rows_were_written_under() {
        let refused = |from| EncryptionStage::Refuse {
            unpublished_from: 4,
            from,
        };
        let settings = at(Accept, None, None)
            .switched(Refuse, 4)
            .switched(UnpublishedOnly, 10)
            .switched(Accept, 15)
            .switched(Refuse, 20)
            .switched(Accept, 25);
        let stages = settings.stages();
        assert_eq!(stages.current, EncryptionStage::Accept);
        // Refusal held for (4, 10], then unpublished-only (from 4) for
        // (10, 15], `accept` for (15, 20], refusal again (from 20) for
        // (20, 25], and `accept` after. A row is judged under the first
        // closed stage it falls at or before; that stage's own cuts leave
        // the rows before them unjudged (3 under the first refusal, 17
        // under the second), as when it was in force.
        assert_eq!(stages.at(3), refused(4));
        assert_eq!(stages.at(7), refused(4));
        assert_eq!(stages.at(12), EncryptionStage::UnpublishedOnly { from: 4 });
        let refused_again = EncryptionStage::Refuse {
            unpublished_from: 20,
            from: 20,
        };
        assert_eq!(stages.at(17), refused_again);
        assert_eq!(stages.at(22), refused_again);
        assert_eq!(stages.at(30), EncryptionStage::Accept);
        assert!(settings.refuses_older_clients());

        // Lowered twice at one position: the second stage held for no row,
        // so the rows through it keep the first's rules.
        let twice = at(Accept, None, None)
            .switched(Refuse, 4)
            .switched(UnpublishedOnly, 10)
            .switched(Accept, 10);
        assert_eq!(twice.earlier.len(), 1);
        assert_eq!(twice.stages().at(7), refused(4));
        assert_eq!(twice.stages().at(11), EncryptionStage::Accept);
    }

    /// The closed stages are stored (`encryption.earlier`) and read back
    /// with the setting; a history this build cannot read fails closed as
    /// an unknown stage does.
    #[test]
    fn the_earlier_stages_read_back_and_an_unreadable_history_reads_as_refusal() {
        let storage = opened(Storage::open_in_memory().unwrap());
        let store = |next, now, allow_lowering| {
            jazz::db::block_on(store(&storage, next, now, allow_lowering)).unwrap()
        };
        store(Refuse, 4, false);
        store(UnpublishedOnly, 10, true);
        let written = store(Accept, 15, true);
        assert_eq!(written.earlier.len(), 2);
        assert_eq!(stored(&storage), written);
        // Raising again keeps the history.
        let raised = store(Refuse, 20, false);
        assert_eq!(raised.earlier, written.earlier);
        assert_eq!(stored(&storage), raised);

        jazz::db::block_on(async {
            let mut statement = storage.prepare(
                "UPDATE _jazz_host_device_account_settings SET value = ?1 WHERE name = ?2",
                false,
            )?;
            statement
                .execute(["sometimes@3", "encryption.earlier"])
                .await
        })
        .unwrap();
        assert_eq!(
            stored(&storage).stages(),
            EncryptionStage::Refuse {
                unpublished_from: u64::MAX,
                from: u64::MAX
            }
            .into()
        );
    }
}
