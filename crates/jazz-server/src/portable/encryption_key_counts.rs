//! `encryption-key-counts` (E2EE_PROTOCOL.md §2.13): the active devices of
//! encrypted accounts, and how many of them published both post-quantum
//! keys, from the core's rows.
//!
//! Each account is replayed as its clients replay it (`AccountReplay`, §2.4)
//! over its public ledger as the core accepted it, under the stage in force
//! where each row was accepted. A device counts when the replay has it
//! active, and as published when the replay counts both its post-quantum
//! keys. The one thing replay weighs that the core cannot is the private
//! evidence (§2.6): a public successor whose private half a client refuses.
//! Only a device of the account can sign one, and its clients then refuse
//! the account until it is repaired.
//!
//! An account whose replay fails, or that has no counting root, counts every
//! device a root or public approval of it names, none as published: more
//! devices unpublished, never fewer.
//!
//! Signatures bind the app's domain, its ID and the environment label the
//! clients open it in. The core does not store that label, so the caller
//! names it. Under a wrong label nothing an approval or a key row signs
//! verifies. An unpublished device with post-quantum key rows that do not
//! count, not being frozen (a wrong label, or rows its device did not
//! sign), is counted in `unverified`.

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{CurrentRow, Db};
use jazz::query::Query;
use jazz::records::Value;
use jazz::storage::SqlConnection;
use jazz::tools::deployment::artifact::system_tables::{
    ACCOUNT_KEYS, ACCOUNT_ROOTS, COMMITMENTS, DEVICE_KEYS, DEVICE_REMOVAL_REQUESTS,
    PUBLIC_ACCOUNT_SUCCESSORS, PUBLIC_DEVICE_APPROVALS, RECOVERY_ROOTS,
};
use jazz_e2ee::protocol::account::ledger::PublicAccountLedger;
use jazz_e2ee::protocol::account::replay::AccountReplay;
use jazz_e2ee::protocol::domain::AppDomain;
use jazz_e2ee::protocol::post_quantum::{self, ClassicalKeys, EarlierStage};
use jazz_e2ee::protocol::records::KeyColumns;
use jazz_e2ee::protocol::records::account::{
    AccountAction, AccountKind, AccountRoot, AccountSealingKey, AccountSuccessorColumns,
    DeviceKeysRow, DeviceRemovalRequest, PublicAccountSuccessor, PublicDeviceApproval,
    RecoveryRoot,
};
use jazz_e2ee::protocol::records::roster::{Commitment, SubjectKind};
use jazz_e2ee::protocol::{Accepted, Position};
use jazz_e2ee::registry::Registry;

use super::encryption_settings::EncryptionSettings;

/// The counts [`device_key_counts`] answers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeviceKeyCounts {
    /// Active devices of encrypted accounts.
    pub total: u64,
    /// Those whose two post-quantum keys count.
    pub published: u64,
    /// Of the rest, those that are not frozen and have post-quantum key rows
    /// that do not count (a wrong label, or rows their device did not sign).
    pub unverified: u64,
}

/// [`DeviceKeyCounts`] over `db`'s current rows, for app `app_id` (its UUID)
/// whose clients open it in environment `environment` (`""` for none), under
/// `settings`. An app without the E2EE tables has none.
pub fn device_key_counts<C: SqlConnection + Send>(
    db: &Db<C>,
    app_id: &str,
    environment: &str,
    settings: &EncryptionSettings,
) -> Result<DeviceKeyCounts, jazz::db::Error> {
    let refused = |error: jazz_e2ee::protocol::ProtocolError| {
        jazz::db::Error::new(jazz::db::ErrorCode::Query, error.to_string())
    };
    let domain = AppDomain::new(app_id, (!environment.is_empty()).then_some(environment))
        .map_err(refused)?;
    let (stage, earlier) = stages(settings);
    let registry = Registry::builtin();
    let mut counts = DeviceKeyCounts::default();
    for ledger in public_ledgers(db)? {
        let state = AccountReplay::new(&ledger, &domain, &registry)
            .map(|replay| replay.with_stage_history(stage, &earlier))
            .and_then(|replay| replay.current());
        let pq_rows = |device: &str| {
            ledger.commitments.iter().any(|row| {
                row.row.subject_kind == SubjectKind::Device
                    && row.row.subject_id == device
                    && is_post_quantum(&row.row)
            })
        };
        match state {
            Ok(Some(state)) => {
                for device in &state.active {
                    counts.total += 1;
                    if state
                        .device_keys(device)
                        .is_some_and(|keys| keys.is_published())
                    {
                        counts.published += 1;
                    } else if !state.is_frozen(device) && pq_rows(device) {
                        counts.unverified += 1;
                    }
                }
            }
            // Not replayable: every device it names, none published.
            _ => {
                let named: BTreeSet<&str> = ledger
                    .roots
                    .iter()
                    .map(|root| root.row.device_id.as_str())
                    .chain(ledger.approvals.iter().map(|a| a.row.device_id.as_str()))
                    .collect();
                for device in named {
                    counts.total += 1;
                    if pq_rows(device) {
                        counts.unverified += 1;
                    }
                }
            }
        }
    }
    Ok(counts)
}

fn is_post_quantum(row: &Commitment) -> bool {
    let mechanism = jazz_e2ee::envelope::Mechanism::new(&row.mechanism, row.version);
    mechanism == post_quantum::SEALING || mechanism == post_quantum::SIGNING
}

/// Every account's public ledger (§2.4) from `db`'s current rows, as a
/// client reads it: each account with a root, approval, successor, recovery
/// root, account key, removal request or commitment, with the key rows of
/// the devices those rows name, through the newest position among them.
/// The authority holds only accepted versions, whose seq is the position.
#[doc(hidden)]
pub fn public_ledgers<C: SqlConnection + Send>(
    db: &Db<C>,
) -> Result<Vec<PublicAccountLedger>, jazz::db::Error> {
    if !db.admits_table(ACCOUNT_ROOTS) {
        return Ok(Vec::new());
    }
    let rows = |table: &str| -> Result<Vec<CurrentRow>, jazz::db::Error> {
        if !db.admits_table(table) {
            return Ok(Vec::new());
        }
        let query = db.prepare_query(&Query::from(table))?;
        jazz::db::block_on(db.all(
            &query,
            jazz::db::ReadOpts {
                tier: jazz::db::ReadTier::LocalOnly,
                ..Default::default()
            },
        ))
    };
    let mut through = 0;
    let mut accounts: BTreeMap<String, (PublicAccountLedger, BTreeSet<String>)> = BTreeMap::new();
    let mut add = |at: Position,
                   account: &str,
                   named: Vec<String>,
                   push: &mut dyn FnMut(&mut PublicAccountLedger)| {
        through = through.max(at.0);
        let (ledger, devices) = accounts.entry(account.to_owned()).or_insert_with(|| {
            (
                PublicAccountLedger::new(account, Position(0)),
                BTreeSet::new(),
            )
        });
        devices.extend(named);
        push(ledger);
    };
    for (at, row) in decoded(rows(ACCOUNT_ROOTS)?, root) {
        let named = vec![row.device_id.clone()];
        let account = row.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, named, &mut |ledger| {
            ledger.roots.extend(row.take())
        });
    }
    for (at, row) in decoded(rows(PUBLIC_DEVICE_APPROVALS)?, approval) {
        let named = vec![row.device_id.clone(), row.signer_id.clone()];
        let account = row.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, named, &mut |ledger| {
            ledger.approvals.extend(row.take())
        });
    }
    for (at, row) in decoded(rows(PUBLIC_ACCOUNT_SUCCESSORS)?, successor) {
        let mut named = vec![row.columns.signer_id.clone()];
        named.extend(row.columns.removed_device_id.clone());
        let account = row.columns.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, named, &mut |ledger| {
            ledger.successors.extend(row.take())
        });
    }
    for (at, row) in decoded(rows(RECOVERY_ROOTS)?, recovery_root) {
        let named = vec![row.signer_id.clone()];
        let account = row.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, named, &mut |ledger| {
            ledger.recovery_roots.extend(row.take())
        });
    }
    for (at, row) in decoded(rows(ACCOUNT_KEYS)?, account_key) {
        let account = row.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, Vec::new(), &mut |ledger| {
            ledger.account_keys.extend(row.take())
        });
    }
    for (at, row) in decoded(rows(DEVICE_REMOVAL_REQUESTS)?, removal_request) {
        let named = vec![row.device_id.clone()];
        let account = row.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, named, &mut |ledger| {
            ledger.removal_requests.extend(row.take())
        });
    }
    for (at, row) in decoded(rows(COMMITMENTS)?, commitment) {
        let named = if row.subject_kind == SubjectKind::Device {
            vec![row.subject_id.clone()]
        } else {
            Vec::new()
        };
        let account = row.account_id.clone();
        let mut row = Some(Accepted::new(at, row));
        add(at, &account, named, &mut |ledger| {
            ledger.commitments.extend(row.take())
        });
    }
    let mut keys: BTreeMap<String, Vec<Accepted<DeviceKeysRow>>> = BTreeMap::new();
    for (at, row) in decoded(rows(DEVICE_KEYS)?, device_keys) {
        through = through.max(at.0);
        keys.entry(row.device_id.clone())
            .or_default()
            .push(Accepted::new(at, row));
    }
    Ok(accounts
        .into_values()
        .map(|(mut ledger, devices)| {
            ledger.through = Position(through);
            for device in devices {
                ledger
                    .keys
                    .extend(keys.get(&device).into_iter().flatten().cloned());
            }
            ledger
        })
        .collect())
}

/// The stage in force and the stricter stages it was lowered from, from
/// the stored settings: a rule holds for rows accepted after its cut, a cut
/// the store lacks judges none.
fn stages(settings: &EncryptionSettings) -> (ClassicalKeys, Vec<EarlierStage>) {
    use jazz::protocol::EncryptionStage;
    let after = |cut: u64| Position(cut.saturating_add(1));
    let keys = |stage: EncryptionStage| match stage {
        EncryptionStage::Accept => ClassicalKeys::Accept,
        EncryptionStage::UnpublishedOnly { from } => {
            ClassicalKeys::UnpublishedOnly { from: after(from) }
        }
        EncryptionStage::Refuse {
            unpublished_from,
            from,
        } => ClassicalKeys::Refuse {
            unpublished_from: after(unpublished_from),
            from: after(from),
        },
    };
    let stages = settings.stages();
    let earlier = stages
        .earlier
        .iter()
        .map(|earlier| EarlierStage {
            stage: keys(earlier.stage),
            until: after(earlier.through),
        })
        .collect();
    (keys(stages.current), earlier)
}

/// Each row's record at its position, leaving out rows that are not one:
/// the decoding of `jazz-e2ee-client`'s `account::rows`, which a client
/// replays from (`public_ledgers_match_the_clients` checks they agree).
fn decoded<T>(rows: Vec<CurrentRow>, decode: fn(&Cells<'_>) -> Option<T>) -> Vec<(Position, T)> {
    rows.iter()
        .filter_map(|row| Some((Position(row.seq().seq), decode(&Cells(row))?)))
        .collect()
}

/// A row's cells, read as the E2EE tables store them (`E2EE_PROTOCOL.md`
/// §1.2): IDs are UUIDs, numbers 64-bit integers, optional columns nullable.
struct Cells<'r>(&'r CurrentRow);

impl Cells<'_> {
    fn value(&self, column: &str) -> Option<Value> {
        match self.0.cell(column)? {
            Value::Nullable(inner) => inner.map(|value| *value),
            value => Some(value),
        }
    }

    fn row_id(&self) -> String {
        self.0.row_uuid().0.to_string()
    }

    fn id(&self, column: &str) -> Option<String> {
        match self.value(column)? {
            Value::Uuid(id) => Some(id.to_string()),
            _ => None,
        }
    }

    fn maybe_id(&self, column: &str) -> Option<Option<String>> {
        match self.value(column) {
            None => Some(None),
            Some(Value::Uuid(id)) => Some(Some(id.to_string())),
            Some(_) => None,
        }
    }

    fn bytes(&self, column: &str) -> Option<Vec<u8>> {
        match self.value(column)? {
            Value::Bytes(bytes) => Some(bytes),
            _ => None,
        }
    }

    fn maybe_bytes(&self, column: &str) -> Option<Option<Vec<u8>>> {
        match self.value(column) {
            None => Some(None),
            Some(Value::Bytes(bytes)) => Some(Some(bytes)),
            Some(_) => None,
        }
    }

    fn text(&self, column: &str) -> Option<String> {
        match self.value(column)? {
            Value::String(text) => Some(text),
            _ => None,
        }
    }

    fn number(&self, column: &str) -> Option<u64> {
        match self.value(column)? {
            Value::I64(number) => u64::try_from(number).ok(),
            _ => None,
        }
    }

    fn version(&self, column: &str) -> Option<u32> {
        u32::try_from(self.number(column)?).ok()
    }
}

fn device_keys(row: &Cells<'_>) -> Option<DeviceKeysRow> {
    Some(DeviceKeysRow {
        id: row.row_id(),
        device_id: row.id("deviceId")?,
        keys: device_keys_columns(row)?,
    })
}

/// A root of a kind this core does not know stays a root whose columns do
/// not match its kind, which replay rejects, as a client decodes it.
fn root(row: &Cells<'_>) -> Option<AccountRoot> {
    let (kind, device_account_public_key, device_account_signature) =
        match AccountKind::parse(&row.text("kind")?) {
            Ok(kind) => (
                kind,
                row.maybe_bytes("deviceAccountPublicKey")?,
                row.maybe_bytes("deviceAccountSignature")?,
            ),
            Err(_) => (AccountKind::App, Some(Vec::new()), None),
        };
    Some(AccountRoot {
        id: row.row_id(),
        ledger_version: row.version("ledgerVersion")?,
        generation: row.number("generation")?,
        account_id: row.id("accountId")?,
        device_id: row.id("deviceId")?,
        epoch_id: row.id("epochId")?,
        kind,
        device_account_public_key,
        device_account_signature,
    })
}

fn approval(row: &Cells<'_>) -> Option<PublicDeviceApproval> {
    Some(PublicDeviceApproval {
        id: row.row_id(),
        account_id: row.id("accountId")?,
        epoch_id: row.id("epochId")?,
        device_id: row.id("deviceId")?,
        signer_id: row.id("signerId")?,
        signature: row.bytes("signature")?,
        recovery_root_id: row.maybe_id("recoveryRootId")?,
        recovery_signature: row.maybe_bytes("recoverySignature")?,
    })
}

fn successor(row: &Cells<'_>) -> Option<PublicAccountSuccessor> {
    Some(PublicAccountSuccessor {
        columns: AccountSuccessorColumns {
            id: row.row_id(),
            account_id: row.id("accountId")?,
            predecessor: row.id("predecessor")?,
            epoch_id: row.id("epochId")?,
            signer_id: row.id("signerId")?,
            action: AccountAction::parse(&row.text("action")?).ok()?,
            removed_device_id: row.maybe_id("removedDeviceId")?,
            retired_recovery_root_ids: row.bytes("retiredRecoveryRootIds")?,
            membership: row.bytes("membership")?,
        },
        revision: row.bytes("revision")?,
        signature: row.bytes("signature")?,
    })
}

fn recovery_root(row: &Cells<'_>) -> Option<RecoveryRoot> {
    Some(RecoveryRoot {
        id: row.row_id(),
        account_id: row.id("accountId")?,
        signer_id: row.id("signerId")?,
        epoch_id: row.id("epochId")?,
        keys: device_keys_columns(row)?,
        signature: row.bytes("signature")?,
    })
}

fn device_keys_columns(row: &Cells<'_>) -> Option<KeyColumns> {
    Some(KeyColumns {
        public_key: row.bytes("publicKey")?,
        mechanism: row.text("mechanism")?,
        version: row.version("version")?,
        signing_public_key: row.bytes("signingPublicKey")?,
        signing_mechanism: row.text("signingMechanism")?,
        signing_version: row.version("signingVersion")?,
    })
}

fn account_key(row: &Cells<'_>) -> Option<AccountSealingKey> {
    Some(AccountSealingKey {
        id: row.row_id(),
        account_id: row.id("accountId")?,
        epoch_id: row.id("epochId")?,
        signer_id: row.id("signerId")?,
        mechanism: row.text("mechanism")?,
        version: row.version("version")?,
        public_key: row.bytes("publicKey")?,
        signature: row.bytes("signature")?,
    })
}

fn removal_request(row: &Cells<'_>) -> Option<DeviceRemovalRequest> {
    Some(DeviceRemovalRequest {
        id: row.row_id(),
        account_id: row.id("accountId")?,
        epoch_id: row.id("epochId")?,
        device_id: row.id("deviceId")?,
        signature: row.bytes("signature")?,
    })
}

fn commitment(row: &Cells<'_>) -> Option<Commitment> {
    Some(Commitment {
        id: row.row_id(),
        account_id: row.id("accountId")?,
        subject_kind: SubjectKind::parse(&row.text("subjectKind")?).ok()?,
        subject_id: row.id("subjectId")?,
        mechanism: row.text("mechanism")?,
        version: row.version("version")?,
        commitment: row.bytes("commitment")?,
        signature: row.bytes("signature")?,
    })
}
