//! `encryption-key-counts` (E2EE_PROTOCOL.md §2.13): the active devices of
//! encrypted accounts, and how many of them published both post-quantum
//! keys, judged from the core's rows with the protocol's signature checks.
//!
//! The count is verified but is not a full replay of each account. Where it
//! can disagree with replay, it errs toward showing more devices as
//! unpublished, never fewer, since an admin raises the stage when
//! `unpublished` reaches 0:
//!
//! - A device counts as active once a root or a public approval of its
//!   account names it, and stops counting only when a `remove-device`
//!   successor removes it, and that successor verifies on an unforked chain
//!   from one of the account's roots, signed by a device of the account that
//!   chain has not removed. Anything else that replay would weigh (a reset,
//!   an approval replay rejects, a successor replay rejects for its private
//!   evidence) leaves the device counted.
//! - A device counts as published only when, for both post-quantum
//!   mechanisms, a row verifies: the device's key row was accepted no later
//!   than it, its signature verifies under the device's classical key over
//!   the bytes signed for the account's newest root generation accepted
//!   before it, and, under `refuse`, it is not a row a device enrolled before
//!   the cut wrote after it. Each row is judged under the stage in force
//!   where it was accepted, also after the stage was lowered.
//!
//! Signatures bind the app's domain, its ID and the environment label the
//! clients open it in. The core does not store that label, so the caller
//! names it. A device whose key rows exist but none of them verifies (a
//! wrong label, or a row its device did not sign) is counted in `unverified`.

use std::collections::{BTreeMap, BTreeSet};

use jazz::db::{CurrentRow, Db};
use jazz::query::Query;
use jazz::records::Value;
use jazz::storage::SqlConnection;
use jazz::tools::deployment::artifact::system_tables::{
    ACCOUNT_ROOTS, COMMITMENTS, DEVICE_KEYS, PUBLIC_ACCOUNT_SUCCESSORS, PUBLIC_DEVICE_APPROVALS,
};
use jazz_e2ee::agility::PublicKey;
use jazz_e2ee::envelope::Mechanism;
use jazz_e2ee::protocol::Position;
use jazz_e2ee::protocol::account::published::{PublishedKey, SubjectKeys, verify_under};
use jazz_e2ee::protocol::domain::{AccountDomain, AppDomain};
use jazz_e2ee::protocol::post_quantum::{self, ClassicalKeys, EarlierStage};
use jazz_e2ee::protocol::records::KeyColumns;
use jazz_e2ee::protocol::records::account::{
    AccountAction, AccountSuccessorColumns, PublicAccountSuccessor,
};
use jazz_e2ee::protocol::records::roster::{Commitment, SubjectKind};
use jazz_e2ee::registry::Registry;

use super::encryption_settings::EncryptionSettings;

/// The counts [`device_key_counts`] answers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeviceKeyCounts {
    /// Active devices of encrypted accounts.
    pub total: u64,
    /// Those whose two post-quantum keys verify and count.
    pub published: u64,
    /// Of the rest, those with post-quantum key rows of which none verifies
    /// under the label given.
    pub unverified: u64,
}

/// One accepted row, as this module reads it.
struct Accepted<T> {
    at: Position,
    record: T,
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
    if !db.admits_table(DEVICE_KEYS) {
        return Ok(DeviceKeyCounts::default());
    }
    let refused = |error: jazz_e2ee::protocol::ProtocolError| {
        jazz::db::Error::new(jazz::db::ErrorCode::Query, error.to_string())
    };
    let domain = AppDomain::new(app_id, (!environment.is_empty()).then_some(environment))
        .map_err(refused)?;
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
    let ledger = Ledger {
        keys: decoded(rows(DEVICE_KEYS)?, device_keys),
        roots: decoded(rows(ACCOUNT_ROOTS)?, root),
        approvals: decoded(rows(PUBLIC_DEVICE_APPROVALS)?, approval),
        successors: decoded(rows(PUBLIC_ACCOUNT_SUCCESSORS)?, successor),
        commitments: decoded(rows(COMMITMENTS)?, commitment),
        stages: stages(settings),
        registry: Registry::builtin(),
    };
    ledger.counts(&domain).map_err(refused)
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

/// The public rows the counts read.
struct Ledger {
    keys: Vec<Accepted<(String, KeyColumns)>>,
    roots: Vec<Accepted<Root>>,
    approvals: Vec<Accepted<(String, String)>>,
    successors: Vec<Accepted<PublicAccountSuccessor>>,
    commitments: Vec<Accepted<Commitment>>,
    /// The stage in force and the stricter ones it was lowered from.
    stages: (ClassicalKeys, Vec<EarlierStage>),
    registry: Registry,
}

/// A root's account, generation, device and first epoch.
struct Root {
    account_id: String,
    generation: u64,
    device_id: String,
    epoch_id: String,
}

/// What a device's key rows show.
#[derive(Default)]
struct Published {
    keys: SubjectKeys,
    /// Some post-quantum row of the device failed its signature.
    unverified: bool,
}

impl Ledger {
    /// The stage a row accepted at `at` is judged under.
    fn stage_at(&self, at: Position) -> ClassicalKeys {
        post_quantum::stage_at(self.stages.0, &self.stages.1, at)
    }

    fn counts(&self, domain: &AppDomain) -> jazz_e2ee::protocol::ProtocolResult<DeviceKeyCounts> {
        // The accounts that admitted each device: a root or a public
        // approval naming it. A device named by two accounts counts once.
        let mut admitted: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for root in &self.roots {
            admitted
                .entry(root.record.account_id.clone())
                .or_default()
                .insert(root.record.device_id.clone());
        }
        for approval in &self.approvals {
            let (account, device) = &approval.record;
            admitted
                .entry(account.clone())
                .or_default()
                .insert(device.clone());
        }
        let mut counts = DeviceKeyCounts::default();
        let mut seen = BTreeSet::new();
        for (account, devices) in &admitted {
            let application = domain.account(account)?;
            let published: BTreeMap<&str, Published> = devices
                .iter()
                .map(|device| {
                    Ok((
                        device.as_str(),
                        self.published(&application, account, device)?,
                    ))
                })
                .collect::<jazz_e2ee::protocol::ProtocolResult<_>>()?;
            let removed = self.removed(&application, account, devices, &published)?;
            for device in devices {
                if removed.contains(device) || !seen.insert(device.clone()) {
                    continue;
                }
                counts.total += 1;
                let shown = &published[device.as_str()];
                if shown.keys.is_published() {
                    counts.published += 1;
                } else if shown.unverified {
                    counts.unverified += 1;
                }
            }
        }
        Ok(counts)
    }

    /// The device's classical signing key and the position of its first key
    /// row accepted no later than `through`. Key rows that disagree on the
    /// key verify nothing.
    fn device_key(&self, device: &str, through: Position) -> Option<(PublicKey, Position)> {
        let mut rows = self
            .keys
            .iter()
            .filter(|row| row.record.0 == device && row.at <= through);
        let first = rows.clone().min_by_key(|row| row.at)?;
        let key = first.record.1.signing_key();
        rows.all(|row| row.record.1.signing_key() == key)
            .then_some((key, first.at))
    }

    /// The account's generation for a row accepted at `at`: that of its
    /// newest root accepted before it, 0 before any.
    fn generation_before(&self, account: &str, at: Position) -> u64 {
        self.roots
            .iter()
            .filter(|root| root.record.account_id == account && root.at < at)
            .map(|root| root.record.generation)
            .max()
            .unwrap_or(0)
    }

    /// Which of the device's post-quantum keys count, and whether any of
    /// its rows failed its signature.
    fn published(
        &self,
        application: &AccountDomain,
        account: &str,
        device: &str,
    ) -> jazz_e2ee::protocol::ProtocolResult<Published> {
        let mut rows: Vec<&Accepted<Commitment>> = self
            .commitments
            .iter()
            .filter(|row| {
                row.record.subject_kind == SubjectKind::Device
                    && row.record.subject_id == device
                    && row.record.account_id == account
            })
            .collect();
        rows.sort_by(|a, b| (a.at, &a.record.id).cmp(&(b.at, &b.record.id)));
        let mut shown = Published::default();
        for row in rows {
            let record = &row.record;
            let mechanism = Mechanism::new(&record.mechanism, record.version);
            let slot = if mechanism == post_quantum::SEALING {
                &mut shown.keys.sealing
            } else if mechanism == post_quantum::SIGNING {
                &mut shown.keys.signing
            } else {
                continue;
            };
            if slot.is_some()
                || record.validate().is_err()
                || post_quantum::key_length(mechanism) != Some(record.commitment.len())
            {
                continue;
            }
            let Some((classical, enrolled)) = self.device_key(device, row.at) else {
                continue;
            };
            if let Some(cut) = self.stage_at(row.at).refuse_cut()
                && row.at >= cut
                && enrolled < cut
            {
                continue;
            }
            let generation = self.generation_before(account, row.at);
            let verified = record
                .signed_bytes(application, generation)
                .and_then(|bytes| {
                    jazz_e2ee::protocol::signing::verify(
                        &self.registry,
                        &classical,
                        &bytes,
                        &record.signature,
                    )
                })
                .unwrap_or(false);
            if !verified {
                shown.unverified = true;
                continue;
            }
            *slot = Some(PublishedKey {
                row_id: record.id.clone(),
                position: row.at,
                key: PublicKey {
                    mechanism: mechanism.into(),
                    bytes: record.commitment.clone(),
                },
            });
        }
        Ok(shown)
    }

    /// The devices of `account` that a verified `remove-device` successor
    /// removes, walking each root's chain while it has exactly one verified
    /// successor, whose signer is a device of the account the chain has not
    /// removed.
    fn removed(
        &self,
        application: &AccountDomain,
        account: &str,
        devices: &BTreeSet<String>,
        published: &BTreeMap<&str, Published>,
    ) -> jazz_e2ee::protocol::ProtocolResult<BTreeSet<String>> {
        let mut next: BTreeMap<&str, Vec<&Accepted<PublicAccountSuccessor>>> = BTreeMap::new();
        for successor in &self.successors {
            if successor.record.columns.account_id == account {
                next.entry(successor.record.columns.predecessor.as_str())
                    .or_default()
                    .push(successor);
            }
        }
        let mut removed = BTreeSet::new();
        for root in self
            .roots
            .iter()
            .filter(|root| root.record.account_id == account)
        {
            let mut chain_removed = BTreeSet::new();
            let mut visited = BTreeSet::new();
            let mut epoch = root.record.epoch_id.as_str();
            while visited.insert(epoch) {
                let [successor] = next.get(epoch).map_or(&[][..], Vec::as_slice) else {
                    break;
                };
                if !self.verifies(application, successor, devices, &chain_removed, published) {
                    break;
                }
                let columns = &successor.record.columns;
                if columns.action == AccountAction::RemoveDevice
                    && let Some(device) = &columns.removed_device_id
                {
                    chain_removed.insert(device.clone());
                }
                epoch = columns.epoch_id.as_str();
            }
            removed.extend(chain_removed);
        }
        Ok(removed)
    }

    /// Whether `successor` is well formed and signed, under the stage, by a
    /// device of the account the chain has not removed.
    fn verifies(
        &self,
        application: &AccountDomain,
        successor: &Accepted<PublicAccountSuccessor>,
        devices: &BTreeSet<String>,
        removed: &BTreeSet<String>,
        published: &BTreeMap<&str, Published>,
    ) -> bool {
        let AccountSuccessorColumns { signer_id, .. } = &successor.record.columns;
        if !devices.contains(signer_id) || removed.contains(signer_id) {
            return false;
        }
        let Some((classical, _)) = self.device_key(signer_id, successor.at) else {
            return false;
        };
        let Ok(bytes) = successor
            .record
            .validate()
            .and_then(|_| successor.record.signed_bytes(application))
        else {
            return false;
        };
        verify_under(
            &self.registry,
            &self.stage_at(successor.at),
            published.get(signer_id.as_str()).map(|shown| &shown.keys),
            &classical,
            successor.at,
            &bytes,
            &successor.record.signature,
        )
        .unwrap_or(false)
    }
}

/// Each row's record, at its position, leaving out rows that are not one.
/// The authority holds only accepted versions, whose seq is the position.
fn decoded<T>(rows: Vec<CurrentRow>, decode: fn(&Cells<'_>) -> Option<T>) -> Vec<Accepted<T>> {
    rows.iter()
        .filter_map(|row| {
            let record = decode(&Cells(row))?;
            Some(Accepted {
                at: Position(row.seq().seq),
                record,
            })
        })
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

fn device_keys(row: &Cells<'_>) -> Option<(String, KeyColumns)> {
    Some((
        row.id("deviceId")?,
        KeyColumns {
            public_key: row.bytes("publicKey")?,
            mechanism: row.text("mechanism")?,
            version: row.version("version")?,
            signing_public_key: row.bytes("signingPublicKey")?,
            signing_mechanism: row.text("signingMechanism")?,
            signing_version: row.version("signingVersion")?,
        },
    ))
}

fn root(row: &Cells<'_>) -> Option<Root> {
    Some(Root {
        account_id: row.id("accountId")?,
        generation: row.number("generation")?,
        device_id: row.id("deviceId")?,
        epoch_id: row.id("epochId")?,
    })
}

fn approval(row: &Cells<'_>) -> Option<(String, String)> {
    Some((row.id("accountId")?, row.id("deviceId")?))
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
