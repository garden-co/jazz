//! This device in its account (`E2EE_PROTOCOL.md` §2.1–§2.7, §2.12, §6.3a;
//! core hooks note H6, H8): the device request, the bootstrap of the
//! account's first device, and the verification of the account at each
//! read: replay of its public rows, the floor that refuses older evidence,
//! the private evidence and the account key.
//!
//! Every step reads the account's rows in one serializable transaction, at
//! one cut (`ledger_read`), so that the authority refuses a publication
//! whose evidence changed before it commits; a conflict reads again. A
//! publication waits until the authority accepts it.

mod devices;
pub(crate) mod rows;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use jazz::db::{Db, ErrorCode, InsertOptions, SubscriptionStream};
use jazz::ids::RowUuid;
use jazz::query::{Operand, Predicate, Query, col, eq, lit};
use jazz::records::Value;
use jazz::tools::OpenTransactionId;
use jazz::tools::deployment::artifact::system_tables::ROTATE_KEYS_SYSTEM_POLICIES;
use jazz::tx::DurabilityTier;
use jazz_e2ee::agility::KeyPair;
use jazz_e2ee::envelope::Mechanism;
use jazz_e2ee::protocol::account::build::{
    ResetPolicy, RootAuthority, RootRecords, RotationRecords, RotationTarget, account_root,
    check_bootstrap_under, check_reset, missing_post_quantum_keys, post_quantum_key_rows, rotate,
};
use jazz_e2ee::protocol::account::published::SubjectKeys;
use jazz_e2ee::protocol::account::{
    AccountEpochKeys, AccountKey, AccountKeyEvidence, AccountReplay, AccountState,
    PrivateAccountLedger, PublicAccountLedger, verify_private,
};
use jazz_e2ee::protocol::post_quantum::{self, ClassicalKeys, PostQuantumKeys};
use jazz_e2ee::protocol::records::account::{
    AccountRoot, AccountSealingKey, DeviceRemovalRequest, DeviceRequest, PublicAccountSuccessor,
    PublicDeviceApproval, RecoveryRoot,
};
use jazz_e2ee::protocol::records::roster::{Commitment, SubjectKind};
use jazz_e2ee::protocol::{Accepted, Position, ProtocolError};

pub use devices::{ApprovedBy, DeviceInfo, DeviceStatus, PendingApproval};

use crate::client::{E2eeClient, SharedRandom};
use crate::error::ClientError;
use crate::state::{AccountCheck, Report};
use rows::{Row, account_id_cell, uuid_cell};

/// Reads and publications that keep meeting concurrent writes give up
/// after this many attempts.
const ATTEMPTS: usize = 5;

const PUBLIC_ACCOUNT_TABLES: [&str; 7] = [
    AccountRoot::TABLE,
    PublicDeviceApproval::TABLE,
    PublicAccountSuccessor::TABLE,
    RecoveryRoot::TABLE,
    AccountSealingKey::TABLE,
    DeviceRemovalRequest::TABLE,
    Commitment::TABLE,
];

/// A subject publishing post-quantum keys: its kind, ID and classical
/// signing pair.
pub(crate) type Subject<'a> = (SubjectKind, &'a str, &'a KeyPair);

/// The keys `subject` still has to publish under `stage` (§2.13), less
/// those it already wrote a row carrying its own derived key of. A row
/// carrying another key, counting or not, does not stop it writing its
/// own: only a subject's own key is known before it publishes it, and the
/// first valid row still counts.
pub(crate) fn unwritten_keys(
    public: &PublicAccountLedger,
    (kind, id, _): Subject<'_>,
    own: &PostQuantumKeys,
    published: &SubjectKeys,
    stage: &ClassicalKeys,
) -> Vec<Mechanism<'static>> {
    let mut missing = missing_post_quantum_keys(published, stage);
    missing.retain(|mechanism| {
        let Some(key) = own_key(own, *mechanism) else {
            return true;
        };
        !public.commitments.iter().any(|row| {
            row.row.subject_kind == kind
                && row.row.subject_id == id
                && row.row.mechanism == mechanism.id
                && row.row.version == mechanism.version
                && row.row.commitment == key.bytes
        })
    });
    missing
}

/// `own`'s public key of `mechanism`.
fn own_key<'k>(
    own: &'k PostQuantumKeys,
    mechanism: Mechanism<'_>,
) -> Option<&'k jazz_e2ee::agility::PublicKey> {
    own.pairs()
        .into_iter()
        .map(|pair| &pair.public)
        .find(|key| key.mechanism.as_mechanism() == mechanism)
}

/// The mechanisms whose counting key for a subject is not the one it
/// derives (§2.13): it cannot replace them, and signs classically while
/// its composite key does not count.
pub(crate) fn mismatched_keys(
    own: &PostQuantumKeys,
    published: &SubjectKeys,
) -> Vec<Mechanism<'static>> {
    [
        (post_quantum::SEALING, published.sealing.as_ref()),
        (post_quantum::SIGNING, published.signing.as_ref()),
    ]
    .into_iter()
    .filter(|(mechanism, counted)| {
        counted.is_some_and(|counted| Some(&counted.key) != own_key(own, *mechanism))
    })
    .map(|(mechanism, _)| mechanism)
    .collect()
}

/// Whether `error`, from publishing post-quantum keys or the rotation to
/// them, is the core rejecting the write (§2.13): a core that refuses
/// them stops the upgrade for this run. A conflict, or a storage, network
/// or other failure, is not.
pub(crate) fn refuses_post_quantum(error: &jazz::db::Error) -> bool {
    error.code == ErrorCode::WriteRejected && !error.is_conflict()
}

trait PublicAccountRow: Sized {
    fn account_id(&self) -> &str;
    fn named_devices(&self) -> Vec<String>;
    fn add_to(row: Accepted<Self>, ledger: &mut PublicAccountLedger);
}

macro_rules! public_account_row {
    ($record:ty, $field:ident, $($account:ident).+, $devices:expr) => {
        impl PublicAccountRow for $record {
            fn account_id(&self) -> &str {
                &self.$($account).+
            }

            fn named_devices(&self) -> Vec<String> {
                ($devices)(self)
            }

            fn add_to(row: Accepted<Self>, ledger: &mut PublicAccountLedger) {
                ledger.$field.push(row);
            }
        }
    };
}

public_account_row!(AccountRoot, roots, account_id, |row: &AccountRoot| vec![
    row.device_id.clone()
]);
public_account_row!(
    PublicDeviceApproval,
    approvals,
    account_id,
    |row: &PublicDeviceApproval| vec![row.device_id.clone(), row.signer_id.clone()]
);
public_account_row!(
    PublicAccountSuccessor,
    successors,
    columns.account_id,
    |row: &PublicAccountSuccessor| {
        let mut devices = vec![row.columns.signer_id.clone()];
        devices.extend(row.columns.removed_device_id.clone());
        devices
    }
);
public_account_row!(
    RecoveryRoot,
    recovery_roots,
    account_id,
    |row: &RecoveryRoot| vec![row.signer_id.clone()]
);
public_account_row!(
    AccountSealingKey,
    account_keys,
    account_id,
    |_: &AccountSealingKey| Vec::new()
);
public_account_row!(Commitment, commitments, account_id, |row: &Commitment| {
    if row.subject_kind == SubjectKind::Device {
        vec![row.subject_id.clone()]
    } else {
        Vec::new()
    }
});
public_account_row!(
    DeviceRemovalRequest,
    removal_requests,
    account_id,
    |row: &DeviceRemovalRequest| vec![row.device_id.clone()]
);

type PublicAccounts = BTreeMap<String, (PublicAccountLedger, BTreeSet<String>)>;

fn group_public_rows<T: PublicAccountRow>(rows: Vec<Accepted<T>>, accounts: &mut PublicAccounts) {
    for row in rows {
        if let Some((ledger, devices)) = accounts.get_mut(row.row.account_id()) {
            devices.extend(row.row.named_devices());
            T::add_to(row, ledger);
        }
    }
}

/// Where this device stands in its account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccountStatus {
    /// The device is active, and holds the account key.
    Active,
    /// The device's request is published; another device of the account
    /// has to approve it (or the account is recovered on it).
    AwaitingApproval,
    /// The account no longer has this device (it was removed, or the
    /// account was reset): its private state was wiped and it enrolled
    /// again as a new device, which awaits approval.
    Reenrolled,
}

/// The account as this device last verified it: its state, the
/// authenticated account key and every account epoch key it reaches, and
/// the public rows the state was replayed from. Keys are cleared on drop
/// and never printed.
pub struct OwnAccount {
    pub state: AccountState,
    pub key: AccountKey,
    pub epoch_keys: AccountEpochKeys,
    pub public: PublicAccountLedger,
}

impl std::fmt::Debug for OwnAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnAccount")
            .field("account", &self.state.account_id)
            .field("epoch", &self.state.epoch_id())
            .finish_non_exhaustive()
    }
}

pub(crate) fn has_removed_devices(state: &AccountState) -> bool {
    !state.removed.is_empty() || state.generation > 0
}

/// The account's rows of one read.
pub(crate) struct AccountRead {
    public: PublicAccountLedger,
    private: PrivateAccountLedger,
    /// Rows of the account that are not records of their tables: evidence
    /// all the same, so an account with any is not empty.
    skipped: usize,
}

/// Why a space step whose commit this client made fails: the client went
/// offline before it saw the authority accept the commit, which reaches
/// the authority with the next connection. Told as a step that failed
/// offline is (`NotObserved`), with this message.
pub(crate) const UNCONFIRMED: &str =
    "committed, but the authority's acceptance needs the link: this client is offline";

/// The error of [`UNCONFIRMED`].
pub(crate) fn unconfirmed() -> jazz::db::Error {
    jazz::db::Error::new(ErrorCode::NotObserved, UNCONFIRMED)
}

/// Runs `step` in a serializable transaction of `db` and abandons its
/// handle afterwards; a conflict reads again, `attempts` times in all, and
/// the last one is the error. Every other outcome is returned as it is.
pub(crate) async fn serializable<T>(
    db: &Db,
    attempts: usize,
    mut step: impl AsyncFnMut(OpenTransactionId) -> Result<T, ClientError>,
) -> Result<T, ClientError> {
    let mut last = None;
    for _ in 0..attempts {
        let tx = OpenTransactionId::new();
        db.begin_serializable(tx).await?;
        // Abandons the transaction when the step ends or is dropped: a
        // caller may stop waiting for it (the runtime puts a background step
        // back when a read is due, or stops waiting offline), and no
        // transaction is left open.
        let abandon = AbandonOnDrop(db, tx);
        // Boxed: the step's state stays off the stack of the loop that
        // polls it.
        let outcome = Box::pin(step(tx)).await;
        drop(abandon);
        let retry = match &outcome {
            Err(ClientError::Database(error)) => error.is_conflict(),
            Err(ClientError::AccountResetPublication { source, .. }) => {
                matches!(source.as_ref(), ClientError::Database(error) if error.is_conflict())
            }
            _ => false,
        };
        if retry {
            last = outcome.err();
        } else {
            return outcome;
        }
    }
    Err(last.expect("an attempt was made"))
}

/// Abandons a serializable transaction's handle when dropped.
pub(crate) struct AbandonOnDrop<'a>(pub(crate) &'a Db, pub(crate) OpenTransactionId);

impl Drop for AbandonOnDrop<'_> {
    fn drop(&mut self) {
        let _ = self.0.abandon_transaction_handle(self.1);
    }
}

/// Marks a serializable transaction's ledger reads as ones only the
/// authority answers (see `Shared::authority_reads`), until dropped.
pub(crate) struct AuthorityReads<'a>(&'a crate::state::Shared, OpenTransactionId);

impl<'a> AuthorityReads<'a> {
    /// Marks `tx` once the host has told the link's state; a host that
    /// never says could not end the wait (see `KeyState::link_reported`).
    pub(crate) fn new(shared: &'a crate::state::Shared, tx: OpenTransactionId) -> Self {
        if shared.keys.borrow().link_reported {
            shared.authority_reads.borrow_mut().insert(tx);
        }
        Self(shared, tx)
    }
}

impl Drop for AuthorityReads<'_> {
    fn drop(&mut self) {
        self.0.authority_reads.borrow_mut().remove(&self.1);
    }
}

fn by_account(table: &str, account: &Value) -> Query {
    Query::from(table).filter(eq(col("accountId"), lit(account.clone())))
}

/// What a transaction's reads left open, kept across them.
#[derive(Default)]
pub(crate) struct ReadTally {
    /// Rows that are not records of their table, left out.
    pub(crate) rows: Cell<usize>,
    /// Whether the global authority did not answer one of the reads
    /// (`LedgerRead::authority`): rows accepted by its cut may be missing.
    pub(crate) unanswered: Cell<bool>,
}

impl E2eeClient {
    /// Reads `query` in transaction `tx`, as records with their positions;
    /// rows that are not records of their table are left out and reported.
    pub(crate) async fn read_rows<R: Row>(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        query: Query,
    ) -> Result<(Vec<Accepted<R>>, u64), ClientError> {
        let read = if self.shared.authority_reads.borrow().contains(&tx) {
            db.tx_ref(tx)
                .ledger_read_query_from_authority(&query)
                .await?
        } else {
            db.tx_ref(tx).ledger_read_query(&query).await?
        };
        #[cfg(any(test, feature = "testing"))]
        if R::TABLE == rows::SPACE_DELIVERIES {
            let bounded = query.filters.iter().any(|filter| matches!(filter,
                Predicate::Eq(Operand::Column(name), _) | Predicate::In(Operand::Column(name), _) if name == "keyEpochId"));
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.delivery_reads.0 += read.rows.len();
            watch.delivery_reads.1 += usize::from(!bounded);
            watch.delivery_reads.2 += 1;
        }
        if !read.authority {
            skipped.unanswered.set(true);
        }
        let mut rows = Vec::with_capacity(read.rows.len());
        for (row, at) in &read.rows {
            match R::decode(row) {
                Some(record) => rows.push(Accepted::new(Position(*at), record)),
                None => {
                    skipped.rows.set(skipped.rows.get() + 1);
                    self.shared.report(Report::SkippedRecord {
                        document: format!("{}/{}", R::TABLE, row.row_uuid().0),
                        reason: "a row that is not a record of its table".to_owned(),
                    });
                }
            }
        }
        Ok((rows, read.through))
    }

    /// The public rows of every account in `account_ids` at the cut of
    /// `tx`: one query per table over all of them, then the device keys
    /// those rows name.
    pub(crate) async fn read_public_many(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        account_ids: &[String],
    ) -> Result<Vec<PublicAccountLedger>, ClientError> {
        let mut accounts = self.read_public_rows(db, tx, skipped, account_ids).await?;
        self.read_public_device_keys(db, tx, skipped, &mut accounts)
            .await?;
        #[cfg(any(test, feature = "testing"))]
        if let Some(hidden) = &self.shared.member_watch.borrow().keys_not_shown_of
            && let Some((account, ..)) = accounts.get_mut(hidden)
        {
            account.keys.clear();
        }
        Ok(account_ids
            .iter()
            .map(|id| accounts.remove(id).expect("every account has a ledger").0)
            .collect())
    }

    async fn read_public_rows(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        account_ids: &[String],
    ) -> Result<PublicAccounts, ClientError> {
        #[cfg(any(test, feature = "testing"))]
        {
            self.shared.member_watch.borrow_mut().public_account_reads += account_ids.len();
        }
        let accounts: Vec<Operand> = account_ids
            .iter()
            .map(|id| account_id_cell(id).map(Operand::Literal))
            .collect::<Result<_, _>>()?;
        let of = |table: &str| {
            Query::from(table).filter(Predicate::In(
                Operand::Column("accountId".to_owned()),
                accounts.clone(),
            ))
        };
        let (
            (roots, through),
            (approvals, _),
            (successors, _),
            (recovery_roots, _),
            (account_keys, _),
            (removal_requests, _),
            (commitments, _),
        ) = futures::try_join!(
            self.read_rows::<AccountRoot>(db, tx, skipped, of(AccountRoot::TABLE)),
            self.read_rows::<PublicDeviceApproval>(
                db,
                tx,
                skipped,
                of(PublicDeviceApproval::TABLE)
            ),
            self.read_rows::<PublicAccountSuccessor>(
                db,
                tx,
                skipped,
                of(PublicAccountSuccessor::TABLE)
            ),
            self.read_rows::<RecoveryRoot>(db, tx, skipped, of(RecoveryRoot::TABLE)),
            self.read_rows::<AccountSealingKey>(db, tx, skipped, of(AccountSealingKey::TABLE)),
            self.read_rows::<DeviceRemovalRequest>(
                db,
                tx,
                skipped,
                of(DeviceRemovalRequest::TABLE)
            ),
            self.read_rows::<Commitment>(db, tx, skipped, of(Commitment::TABLE)),
        )?;
        let mut accounts: PublicAccounts = account_ids
            .iter()
            .map(|id| {
                (
                    id.clone(),
                    (
                        PublicAccountLedger::new(id, Position(through)),
                        BTreeSet::new(),
                    ),
                )
            })
            .collect();
        group_public_rows(roots, &mut accounts);
        group_public_rows(approvals, &mut accounts);
        group_public_rows(successors, &mut accounts);
        group_public_rows(recovery_roots, &mut accounts);
        group_public_rows(account_keys, &mut accounts);
        group_public_rows(removal_requests, &mut accounts);
        group_public_rows(commitments, &mut accounts);
        Ok(accounts)
    }

    async fn read_public_device_keys(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        skipped: &ReadTally,
        accounts: &mut PublicAccounts,
    ) -> Result<(), ClientError> {
        let wanted: BTreeSet<_> = accounts.values().flat_map(|(_, devices)| devices).collect();
        if !wanted.is_empty() {
            let ids = wanted
                .iter()
                .filter_map(|id| uuid_cell(id))
                .map(Operand::Literal)
                .collect();
            let query = Query::from(rows::DEVICE_KEYS)
                .filter(Predicate::In(Operand::Column("deviceId".to_owned()), ids));
            let (keys, _) = self
                .read_rows::<jazz_e2ee::protocol::records::account::DeviceKeysRow>(
                    db, tx, skipped, query,
                )
                .await?;
            for key in keys {
                for (ledger, named) in accounts.values_mut() {
                    if named.contains(&key.row.device_id) {
                        ledger.keys.push(key.clone());
                    }
                }
            }
        }
        Ok(())
    }

    /// The account's public and private rows at the cut of `tx`.
    async fn read_account(
        &self,
        db: &Db,
        tx: OpenTransactionId,
    ) -> Result<AccountRead, ClientError> {
        let skipped = ReadTally::default();
        let account_id = self.shared.account_id.clone();
        // The private tables hold only the account's own rows for its own
        // sessions (R4–R9).
        let (identities, _) = self
            .read_rows(db, tx, &skipped, Query::from(rows::ACCOUNT_IDENTITIES))
            .await?;
        // Identity pins the cut. The remaining account rows are independent
        // until their device IDs are needed by the device key query.
        let private = async {
            futures::try_join!(
                self.read_rows::<DeviceRequest>(
                    db,
                    tx,
                    &skipped,
                    Query::from(rows::DEVICE_REQUESTS)
                ),
                self.read_rows(db, tx, &skipped, Query::from(rows::DEVICE_CHALLENGES)),
                self.read_rows(db, tx, &skipped, Query::from(rows::DEVICE_PROOFS)),
                self.read_rows(db, tx, &skipped, Query::from(rows::DEVICE_APPROVALS)),
                self.read_rows(db, tx, &skipped, Query::from(rows::DEVICE_DELIVERIES)),
            )
        };
        let account = match account_id_cell(&account_id) {
            Ok(account) => account,
            Err(error) => {
                // These private reads precede the invalid account ID error.
                private.await?;
                return Err(error.into());
            }
        };
        let (
            ((requests, _), (challenges, _), (proofs, _), (private_approvals, _), (deliveries, _)),
            (private_successors, _),
            (recovery_deliveries, _),
            mut accounts,
        ) = futures::try_join!(
            private,
            self.read_rows(
                db,
                tx,
                &skipped,
                by_account(rows::ACCOUNT_SUCCESSORS, &account)
            ),
            self.read_rows(db, tx, &skipped, Query::from(rows::RECOVERY_DELIVERIES)),
            self.read_public_rows(db, tx, &skipped, std::slice::from_ref(&account_id)),
        )?;
        accounts
            .get_mut(&account_id)
            .expect("own account has a ledger")
            .1
            .extend(requests.iter().map(|r| r.row.id.clone()));
        self.read_public_device_keys(db, tx, &skipped, &mut accounts)
            .await?;
        let (public, _) = accounts
            .remove(&account_id)
            .expect("own account has a ledger");
        let through = public.through;
        Ok(AccountRead {
            public,
            private: PrivateAccountLedger {
                through,
                identities,
                requests,
                challenges,
                proofs,
                approvals: private_approvals,
                deliveries,
                successors: private_successors,
                recovery_deliveries,
            },
            skipped: skipped.rows.get(),
        })
    }

    /// Stages `record` in transaction `tx`.
    pub(crate) async fn stage<R: Row>(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        record: &R,
    ) -> Result<(), ClientError> {
        let cells = record.cells().ok_or(ProtocolError::InvalidRecord(
            "a record with an ID that is not a UUID",
        ))?;
        let row = uuid::Uuid::parse_str(record.id())
            .map_err(|_| ProtocolError::InvalidRecord("a record with an ID that is not a UUID"))?;
        db.tx_ref(tx)
            .insert(
                R::TABLE,
                cells,
                InsertOptions {
                    row_id: Some(RowUuid(row)),
                    ..Default::default()
                },
            )
            .await?;
        Ok(())
    }

    async fn stage_root(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        records: &RootRecords,
    ) -> Result<(), ClientError> {
        self.stage(db, tx, &records.identity).await?;
        self.stage(db, tx, &records.root).await?;
        self.stage(db, tx, &records.account_key).await
    }

    pub(super) async fn stage_rotation(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        records: &RotationRecords,
    ) -> Result<(), ClientError> {
        self.stage(db, tx, &records.private).await?;
        self.stage(db, tx, &records.public).await?;
        for delivery in &records.recovery_deliveries {
            self.stage(db, tx, delivery).await?;
        }
        if let Some(classical) = &records.classical_account_key {
            self.stage(db, tx, classical).await?;
        }
        self.stage(db, tx, &records.account_key).await
    }

    /// Commits `tx` and waits until the authority accepts it, if `tx` was
    /// read and staged under the stage the core holds now
    /// ([`Self::check_stage`]).
    pub(crate) async fn publish(
        &self,
        db: &Db,
        tx: OpenTransactionId,
    ) -> Result<(), jazz::db::Error> {
        self.check_stage(db)?;
        let receipt = db.commit_serializable_handle(tx).await?;
        #[cfg(any(test, feature = "testing"))]
        self.confirmation_hold().await;
        db.wait_for_transaction(receipt.0, DurabilityTier::Global)
            .await?;
        Ok(())
    }

    /// Waits while a test holds commits' confirmations (see
    /// `E2eeClient::hold_confirmations_for_test`).
    #[cfg(any(test, feature = "testing"))]
    async fn confirmation_hold(&self) {
        std::future::poll_fn(|_| {
            let mut watch = self.shared.member_watch.borrow_mut();
            watch.confirmation_held = watch.hold_confirmations;
            if watch.confirmation_held {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
    }

    /// [`Self::publish`] for a space step (a delivery, rotation or repair
    /// batch) that runs while the client may go offline: the commit goes
    /// out as in `publish`, and the wait for the authority's acceptance ends
    /// when the client is told it is offline. `Ok(true)`: accepted;
    /// `Ok(false)`: committed but not seen accepted. Such a commit is
    /// queued for upload and reaches the authority with the next
    /// connection, unless the authority refuses it then; a later step reads
    /// the authority again, so it is never made twice.
    pub(crate) async fn publish_unless_offline(
        &self,
        db: &Db,
        tx: OpenTransactionId,
    ) -> Result<bool, ClientError> {
        self.check_stage(db)?;
        let receipt = db.commit_serializable_handle(tx).await?;
        self.accepted_unless_offline(db, receipt).await
    }

    /// Whether the authority accepted the transaction of `receipt`: `false`
    /// if the client went offline before it was known.
    pub(crate) async fn accepted_unless_offline(
        &self,
        db: &Db,
        receipt: jazz::db::TxReceipt,
    ) -> Result<bool, ClientError> {
        let accepted = async {
            #[cfg(any(test, feature = "testing"))]
            self.confirmation_hold().await;
            db.wait_for_transaction(receipt.0, DurabilityTier::Global)
                .await?;
            Ok(true)
        };
        let accepted = std::pin::pin!(accepted);
        let offline = std::pin::pin!(self.until_offline());
        match futures::future::select(accepted, offline).await {
            futures::future::Either::Left((outcome, _)) => outcome,
            futures::future::Either::Right(((), _)) => Ok(false),
        }
    }

    /// Brings this device into its account and verifies the account:
    ///
    /// - without a request of this device, publishes one, with its public
    ///   key projection (§2.2);
    /// - in an account with no evidence at all, bootstraps it with this
    ///   device (§2.3): its identity, public root (signed by the device-account
    ///   identity for a device-account account) and the sealing key record of
    ///   the first epoch, in one transaction;
    /// - otherwise replays the account at one cut and checks it against the
    ///   floor this device stored (§2.4, "Floors"): an older read is
    ///   `stale-state`, a replaced root `root-not-mine` (both errors); a
    ///   device the account no longer has wipes this account's private state
    ///   and enrols again as a new device ([`AccountStatus::Reenrolled`]).
    ///   An active device then verifies the private evidence, acquires the
    ///   account key (§2.6, §2.7) and advances its floor.
    ///
    /// If the protocol refuses the account evidence the server returns,
    /// [`E2eeClient::with_account`] returns `None` until a read verifies
    /// the account again. Refused actions, local cryptographic failures
    /// and database errors preserve the last verified account.
    ///
    /// Needs the authority: every read is a ledger read.
    pub async fn ensure_account(&self, db: &Db) -> Result<AccountStatus, ClientError> {
        self.awaiting_read.borrow_mut().take();
        let mut reenrolled = false;
        for _ in 0..ATTEMPTS {
            self.ensure_open()?;
            self.observe_stage(db);
            let tx = OpenTransactionId::new();
            db.begin_serializable(tx).await?;
            // Abandoned however the step ends, also when the runtime stops
            // waiting for it (see `E2eeClient::while_online`).
            let abandon = AbandonOnDrop(db, tx);
            let outcome = Box::pin(self.step(db, tx)).await;
            drop(abandon);
            if matches!(outcome, Ok(Step::Done(_))) {
                self.shared.account_check.set(AccountCheck::None);
                *self.shared.account_dropped.borrow_mut() = None;
            }
            match outcome {
                Ok(Step::Again) => continue,
                Ok(Step::Done(status))
                    if reenrolled && status == AccountStatus::AwaitingApproval =>
                {
                    return Ok(AccountStatus::Reenrolled);
                }
                Ok(Step::Done(status)) => return Ok(status),
                Ok(Step::Reenrolled) => {
                    reenrolled = true;
                    continue;
                }
                Err(ClientError::Database(error)) if error.is_conflict() => continue,
                Err(error) => return Err(self.forget_account_on(error)),
            }
        }
        Err(ClientError::Database(jazz::db::Error::new(
            ErrorCode::TransactionConflict,
            "the account kept changing while this device read it",
        )))
    }

    async fn step(&self, db: &Db, tx: OpenTransactionId) -> Result<Step, ClientError> {
        let read = self.read_account(db, tx).await?;
        let device = self.shared.device()?.clone();
        let writer = self.writer()?;
        // A device that verified this account before checks every read
        // against its floor before it stages anything: a server that shows
        // it less (an empty account, an older state, no request of its own)
        // gets nothing published.
        if self.check_floor_first(&read, &device.id).await? == FloorCheck::NoLongerActive {
            self.reenrol().await?;
            return Ok(Step::Reenrolled);
        }
        let requested = read
            .private
            .requests
            .iter()
            .any(|request| request.row.id == device.id);
        if !requested {
            self.stage(db, tx, &device.request()).await?;
            let keys = device.keys_row(&mut **self.shared.random.borrow_mut())?;
            self.stage(db, tx, &keys).await?;
            // Its post-quantum keys go with its request (§2.13).
            if let Some(post_quantum) = device.post_quantum.as_ref() {
                let replay = self.account_replay(&read.public)?;
                let subject = (SubjectKind::Device, device.id.as_str(), &device.signing);
                let both = [post_quantum::SEALING, post_quantum::SIGNING];
                self.stage_key_rows(db, tx, &replay, subject, post_quantum, &both)
                    .await?;
            }
            self.publish(db, tx).await?;
            return Ok(Step::Again);
        }
        if self.publish_device_keys(db, tx, &read, &device).await? {
            return Ok(Step::Again);
        }
        if read.public.is_empty() && !read.private.has_history() && read.skipped == 0 {
            let permit = check_bootstrap_under(
                &writer,
                self.classical_keys(),
                &device,
                &read.public,
                &read.private,
            )?;
            let records = account_root(
                &writer,
                &device,
                &permit,
                self.device_account
                    .borrow()
                    .as_ref()
                    .map_or(RootAuthority::App, RootAuthority::DeviceAccount),
                &mut **self.shared.random.borrow_mut(),
            )?;
            self.stage_root(db, tx, &records).await?;
            self.publish(db, tx).await?;
            return Ok(Step::Again);
        }

        let replay = self.account_replay(&read.public)?;
        let Some(state) = replay.current()? else {
            // Evidence without a counting root: nothing this device can
            // verify or bootstrap over.
            return Err(ProtocolError::InconsistentEvidence.into());
        };
        let through = read.public.through;
        if let Some(identity) = self.device_account.borrow().as_ref() {
            state.check_device_account(identity)?;
        }
        let floor = state.floor(through, Some(&device.id));
        if !state.is_active(&device.id) {
            match self
                .advance_floor_to(&self.shared.account_id, &floor, &state)
                .await
            {
                // Another tab saw this device active since this step's floor
                // check: checked again, the device enrols anew.
                Err(ClientError::Protocol(ProtocolError::DeviceNoLongerActive)) => {
                    return Ok(Step::Again);
                }
                stored => stored?,
            }
            drop(replay);
            *self.awaiting_read.borrow_mut() = Some(Rc::new(read));
            return Ok(Step::Done(AccountStatus::AwaitingApproval));
        }
        let evidence = verify_private(&replay, &state, &read.private)?;
        let keys = AccountKeyEvidence::new(&replay, &state, &evidence)?;
        let (key, epoch_keys) =
            keys.acquire_with_epoch_keys(&device.id, &device.sealing_pairs())?;
        self.advance_floor_to(&self.shared.account_id, &floor, &state)
            .await?;
        if self
            .rotate_to_post_quantum(db, tx, &replay, &state, &device, &key)
            .await?
        {
            return Ok(Step::Again);
        }
        {
            // A new account epoch (a device removed, wherever that was
            // done) may supersede the epoch a space's current version was
            // sealed to: each space's mark is evaluated again before this
            // runtime's next write to it.
            let mut keys = self.shared.keys.borrow_mut();
            let removals = has_removed_devices(&state);
            if keys.evaluated_epoch.as_deref() != Some(state.epoch_id()) {
                keys.rotation_evaluated.clear();
                keys.evaluated_epoch = Some(state.epoch_id().to_owned());
                // A removal of this account's own makes every space one
                // with a member that removed a device.
                if removals {
                    keys.space_removals.clear();
                }
            }
        }
        let conflicts = epoch_keys.non_derived_sealing_keys().to_vec();
        let unsupported = epoch_keys.unsupported_sealing_keys().to_vec();
        *self.account.borrow_mut() = Some(OwnAccount {
            state,
            key,
            epoch_keys,
            public: read.public.clone(),
        });
        *self.verified_read.borrow_mut() = Some(Rc::new(read));
        for conflict in &conflicts {
            self.shared.conflicting_account_key(conflict);
        }
        for record in unsupported {
            self.shared.event(
                format!("unsupported-account-key:{}", record.record_id),
                Report::UnsupportedAccountKey {
                    record_id: record.record_id,
                    signer_id: record.signer_id,
                    capability: record.capability,
                },
            );
        }
        Ok(Step::Done(AccountStatus::Active))
    }

    /// The `encryption.classicalKeys` stage this client replays and writes
    /// under (§2.13): as the core last sent it, `accept` until it has.
    pub(crate) fn classical_keys(&self) -> ClassicalKeys {
        self.shared.classical_keys.get().unwrap_or_default()
    }

    /// Takes the stage `db`'s core last sent (§2.13), with the stricter
    /// stages it was lowered from. The core's cut is the newest position
    /// it had accepted when the stage began, and the rule holds for rows
    /// accepted after it: a record at `cut + 1` on. A lowered stage held
    /// through the newest position accepted when it was lowered.
    pub(crate) fn observe_stage(&self, db: &Db) {
        // Taken first: a stage that arrives while this reads makes the
        // version differ at the write.
        self.shared
            .classical_keys_version
            .set(Some(db.encryption_stage_version()));
        let (current, earlier) = core_stage(db);
        self.shared.classical_keys.set(current);
        *self.shared.earlier_classical_keys.borrow_mut() = earlier;
    }

    /// Whether this client may write under the stage it last took
    /// ([`Self::observe_stage`]). A replica whose upstream sends the stage
    /// (or whose link has not said yet) and that holds none does not know
    /// it: nothing is written until it arrives (`not-observed`). A replica
    /// whose core predates the stage writes under `accept`, and an
    /// authority under the stage its host set. A stage that changed since
    /// it was taken is taken again, and the write is a conflict, so the
    /// caller reads and stages again under it.
    ///
    /// A link whose transport reports its features says whether it sends
    /// the stage once its `Welcome` arrives, and every core and relay that
    /// negotiated it then sends one (a relay whose own upstream did not
    /// negotiate it sends `accept`). A link whose transport never reports
    /// its features, such as a plain `connectUpstream` link in wasm or napi,
    /// stays unknown for good: a client on it writes nothing unless a stage
    /// arrives over it. Until a link has said, and with no upstream or while
    /// disconnected, nothing is written, as an account write waits for the
    /// authority in any case.
    pub(crate) fn check_stage(&self, db: &Db) -> Result<(), jazz::db::Error> {
        if self.stage_awaited(db) {
            return Err(jazz::db::Error::new(
                ErrorCode::NotObserved,
                "the core's encryption stage has not arrived yet",
            ));
        }
        if self.shared.classical_keys_version.get() != Some(db.encryption_stage_version()) {
            self.observe_stage(db);
            return Err(jazz::db::Error::new(
                ErrorCode::TransactionConflict,
                "the core's encryption stage changed while this client read",
            ));
        }
        Ok(())
    }

    /// Whether a write would be refused now for want of the core's
    /// encryption stage, which the link may still send: the `not-observed`
    /// case of [`Self::check_stage`].
    pub(crate) fn stage_awaited(&self, db: &Db) -> bool {
        db.encryption_stages().is_none()
            && !db.is_authority()
            && db.upstream_sends_encryption_stage() != Some(false)
    }

    /// Whether `read`, the stages a chain was checked under, are the ones
    /// `db`'s core holds now, and the core sent them (or predates the
    /// stage, or is the authority). Takes nothing: a write's stage check
    /// still compares against the stage it last took.
    pub(crate) fn stage_settled(
        &self,
        db: &Db,
        read: &jazz_e2ee::protocol::post_quantum::StageHistory,
    ) -> bool {
        if self.stage_awaited(db) {
            return false;
        }
        let (current, earlier) = core_stage(db);
        current.unwrap_or_default() == read.current && earlier == read.earlier
    }

    /// Whether this device ever verified its account on this store (it
    /// stores a floor when it does): one that never did writes its request
    /// in its first verification. A floor record that was skipped (damaged,
    /// failing its checks, or of a format this runtime does not read) still
    /// shows a verification ran, so it counts.
    pub(crate) async fn verified_before(&self) -> bool {
        self.has_floor_record(&self.shared.account_id).await
    }

    /// The stricter stages the core lowered [`Self::classical_keys`] from.
    pub(crate) fn earlier_classical_keys(
        &self,
    ) -> Vec<jazz_e2ee::protocol::post_quantum::EarlierStage> {
        self.shared.earlier_classical_keys.borrow().clone()
    }

    /// Whether the core sent the stage: a core that predates it refuses
    /// the `rotate-keys` successor, so none is written.
    fn core_knows_classical_keys(&self) -> bool {
        self.shared.classical_keys.get().is_some()
    }

    /// The replay of `public` under the client's stage.
    pub(crate) fn account_replay<'a>(
        &'a self,
        public: &'a PublicAccountLedger,
    ) -> Result<AccountReplay<'a>, ClientError> {
        Ok(
            AccountReplay::new(public, &self.shared.domain, &self.shared.registry)?
                .with_stage_history(self.classical_keys(), &self.earlier_classical_keys()),
        )
    }

    /// Publishes this device's missing post-quantum keys (§2.13) in a
    /// transaction of their own, once its key row is accepted. Returns
    /// whether it published or was refused.
    async fn publish_device_keys(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        read: &AccountRead,
        device: &jazz_e2ee::protocol::account::build::LocalDevice,
    ) -> Result<bool, ClientError> {
        let Some(keys) = device.post_quantum.as_ref() else {
            return Ok(false);
        };
        if self.post_quantum_refused.get() {
            return Ok(false);
        }
        let replay = self.account_replay(&read.public)?;
        let published = replay.device_keys(&device.id)?;
        if published.classical_position.is_none() {
            return Ok(false);
        }
        let stage = self.classical_keys();
        if published.is_frozen(&stage) {
            self.shared.event(
                format!("device-frozen:{}", device.id),
                Report::DeviceFrozen {
                    device_id: device.id.clone(),
                },
            );
            return Ok(false);
        }
        let subject = (SubjectKind::Device, device.id.as_str(), &device.signing);
        self.report_key_mismatches(subject, keys, &published);
        let missing = unwritten_keys(&read.public, subject, keys, &published, &stage);
        if missing.is_empty() {
            return Ok(false);
        }
        self.stage_key_rows(db, tx, &replay, subject, keys, &missing)
            .await?;
        self.publish_post_quantum(db, tx).await
    }

    /// Stages the rows that publish `subject`'s post-quantum keys of
    /// `mechanisms` (§2.13), signed by its classical key over the
    /// account's generation as of the rows.
    pub(crate) async fn stage_key_rows(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        replay: &AccountReplay<'_>,
        (kind, id, classical): Subject<'_>,
        keys: &PostQuantumKeys,
        mechanisms: &[Mechanism<'_>],
    ) -> Result<(), ClientError> {
        let through = replay.ledger().through;
        let generation = replay.generation_before(Position(through.0.saturating_add(1)))?;
        let rows = post_quantum_key_rows(
            &self.writer()?,
            generation,
            kind,
            id,
            classical,
            keys,
            mechanisms,
            &mut SharedRandom(&self.shared.random),
        )?;
        for row in &rows {
            self.stage(db, tx, row).await?;
        }
        Ok(())
    }

    /// Publishes post-quantum key rows or the rotation to them. The core
    /// rejecting the write ([`refuses_post_quantum`]) is reported once and
    /// stops this client trying again in this run; the account carries on
    /// with classical keys. Any other error, a conflict included, is
    /// returned, and a later read tries again. Returns whether anything was
    /// published or refused.
    async fn publish_post_quantum(
        &self,
        db: &Db,
        tx: OpenTransactionId,
    ) -> Result<bool, ClientError> {
        match self.publish(db, tx).await {
            Ok(()) => Ok(true),
            Err(error) if refuses_post_quantum(&error) => {
                self.post_quantum_refused_by(&error);
                Ok(true)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Reports, once per run, each mechanism whose counting key for
    /// `subject` is not the one it derives (§2.13).
    pub(crate) fn report_key_mismatches(
        &self,
        (kind, id, _): Subject<'_>,
        own: &PostQuantumKeys,
        published: &SubjectKeys,
    ) {
        for mechanism in mismatched_keys(own, published) {
            self.shared.event(
                format!(
                    "post-quantum-key-mismatch:{}:{id}:{}",
                    kind.as_str(),
                    mechanism.id
                ),
                Report::PostQuantumKeyMismatch {
                    subject_kind: kind,
                    subject_id: id.to_owned(),
                    mechanism: mechanism.id.to_owned(),
                },
            );
        }
    }

    /// Notes that the core refused post-quantum keys, and reports it.
    pub(crate) fn post_quantum_refused_by(&self, error: &dyn std::fmt::Display) {
        self.post_quantum_refused.set(true);
        self.shared.event(
            "post-quantum-keys-refused".to_owned(),
            Report::PostQuantumKeysRefused {
                reason: error.to_string(),
            },
        );
    }

    /// Starts a `rotate-keys` epoch when the account's key should move to
    /// post-quantum keys (§2.13), if the core knows the stage. Returns
    /// whether it published. A rotation some device cannot be sealed to yet
    /// is left for a later read. Under system policies that don't allow the
    /// action (version 1) nothing is written: that is reported once per
    /// run, naming the version the app must move to.
    async fn rotate_to_post_quantum(
        &self,
        db: &Db,
        tx: OpenTransactionId,
        replay: &AccountReplay<'_>,
        state: &AccountState,
        device: &jazz_e2ee::protocol::account::build::LocalDevice,
        key: &AccountKey,
    ) -> Result<bool, ClientError> {
        // A frozen device's signature on the rotation would never count.
        if !self.core_knows_classical_keys()
            || self.post_quantum_refused.get()
            || replay.device_keys(&device.id)?.is_frozen(&state.stage)
            || !replay.needs_key_rotation(state)?
        {
            return Ok(false);
        }
        let policies = self.system_policies();
        if !policies.rotates_keys() {
            self.shared.event(
                "post-quantum-rotation-needs-system-policies".to_owned(),
                Report::PostQuantumRotationNeedsSystemPolicies {
                    version: policies.number(),
                    required: ROTATE_KEYS_SYSTEM_POLICIES,
                },
            );
            return Ok(false);
        }
        let records = match rotate(
            &self.writer()?,
            state,
            device,
            key,
            &RotationTarget::RotateKeys,
            &mut **self.shared.random.borrow_mut(),
        ) {
            Ok(records) => records,
            Err(ProtocolError::Refused(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        self.stage_rotation(db, tx, &records).await?;
        self.publish_post_quantum(db, tx).await
    }

    /// Resets the account on this device (§2.11): a new generation whose
    /// only device is this one, for an account of the application's own
    /// sign-in that lost every device and recovery, where the application
    /// allows resets. The account's other devices are no longer active in
    /// it: each wipes its private state and enrolls again when it next
    /// verifies the account. Earlier space keys are not carried over.
    /// Needs the authority.
    pub async fn reset_account(&self, db: &Db) -> Result<AccountStatus, ClientError> {
        self.serializable(db, async |tx| self.reset_step(db, tx).await)
            .await?;
        self.ensure_account(db).await
    }

    async fn reset_step(&self, db: &Db, tx: OpenTransactionId) -> Result<(), ClientError> {
        let read = self.read_account(db, tx).await?;
        let (_, state, device) = self.account_state_and_device(&read).await?;
        let writer = self.writer()?;
        let policy = ResetPolicy {
            device_account: self.device_account.borrow().is_some(),
            allow_account_reset: self.allow_account_reset(),
        };
        let permit = check_reset(
            &writer,
            policy,
            &state,
            &device,
            &read.public,
            &read.private,
        )?;
        let records = account_root(
            &writer,
            &device,
            &permit,
            RootAuthority::App,
            &mut **self.shared.random.borrow_mut(),
        )?;
        let publication_error = |source, refused| ClientError::AccountResetPublication {
            record_ids: Box::new([
                records.identity.id.clone(),
                records.root.id.clone(),
                records.account_key.id.clone(),
            ]),
            refused,
            source: Box::new(source),
        };
        self.clear_verified_history().await?;
        async { self.stage_root(db, tx, &records).await }
            .await
            .map_err(|error| publication_error(error, true))?;
        self.publish(db, tx).await.map_err(|error| {
            let refused = error.code == ErrorCode::WriteRejected || error.is_conflict();
            publication_error(error.into(), refused)
        })
    }

    /// Checks `read` against this device's floor for its account, if it has
    /// one (§2.4, "Floors"). The floor was stored once the device had
    /// published its request and verified the account, so a read that
    /// shows less (no counting root, an earlier cut or generation, a
    /// chain without the floor's epoch, or no request of this device) is
    /// `stale-state`, and a replaced root `root-not-mine`; nothing is
    /// staged on such a read.
    async fn check_floor_first(
        &self,
        read: &AccountRead,
        device_id: &str,
    ) -> Result<FloorCheck, ClientError> {
        let Some(floor) = self.floor(&self.shared.account_id).await else {
            return Ok(FloorCheck::NoFloor);
        };
        let replay = self.account_replay(&read.public)?;
        let Some(state) = replay.current()? else {
            return Err(ProtocolError::StaleState.into());
        };
        match state.check_floor(read.public.through, &floor) {
            Ok(()) => {}
            Err(ProtocolError::DeviceNoLongerActive) => return Ok(FloorCheck::NoLongerActive),
            Err(error) => return Err(error.into()),
        }
        if !read
            .private
            .requests
            .iter()
            .any(|request| request.row.id == device_id)
        {
            return Err(ProtocolError::StaleState.into());
        }
        Ok(FloorCheck::Passed)
    }

    /// Forgets the last verified account when the protocol refuses the
    /// evidence returned by a later read or the read shows this device is
    /// no longer active. All other errors keep the account by default, so
    /// new error kinds must be explicitly identified as reasons to
    /// invalidate verified state.
    pub(crate) fn forget_account_on(&self, error: ClientError) -> ClientError {
        if matches!(
            &error,
            ClientError::Protocol(
                ProtocolError::StaleState
                    | ProtocolError::RootNotMine
                    | ProtocolError::DeviceNoLongerActive
                    | ProtocolError::Intrinsic(_)
                    | ProtocolError::InconsistentEvidence
                    | ProtocolError::InvalidRecord(_)
                    | ProtocolError::AccountKeyUnavailable
                    | ProtocolError::Unsupported(_),
            )
        ) {
            if self.account.borrow_mut().take().is_some() {
                self.shared.account_check.set(AccountCheck::Owed);
                *self.shared.account_dropped.borrow_mut() = Some(error.clone());
            }
            *self.verified_read.borrow_mut() = None;
            *self.awaiting_read.borrow_mut() = None;
        }
        error
    }

    /// Why this device has no verified account now.
    pub(crate) fn no_account(&self) -> ClientError {
        match &*self.shared.account_dropped.borrow() {
            Some(error) => ClientError::AccountDropped(Box::new(error.clone())),
            None => ClientError::NoAccount,
        }
    }

    /// Calls `f` with the last verified account while this device is active
    /// in it. The verified account is cleared when a later read is refused
    /// or shows this device is no longer active. Refused actions, local
    /// cryptographic failures and database errors preserve it.
    pub fn with_account<T>(&self, f: impl FnOnce(&OwnAccount) -> T) -> Option<T> {
        self.account.borrow().as_ref().map(f)
    }

    /// Subscriptions to this account's public rows that change its state:
    /// roots, approvals, successors, recovery roots, sealing keys and
    /// removal requests (core hooks note H6). When one changes, the caller
    /// verifies the account again ([`E2eeClient::ensure_account`]).
    pub async fn watch_account(&self, db: &Db) -> Result<AccountWatch, ClientError> {
        let account = account_id_cell(&self.shared.account_id)?;
        let mut streams = Vec::new();
        for table in PUBLIC_ACCOUNT_TABLES {
            let prepared = db.prepare_query(&by_account(table, &account))?;
            streams.push(db.subscribe(&prepared, Default::default()).await?);
        }
        Ok(AccountWatch {
            streams,
            taken: false,
        })
    }
}

/// How a read compares with this device's floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FloorCheck {
    /// The device has no floor for the account yet.
    NoFloor,
    Passed,
    /// The account no longer has this device.
    NoLongerActive,
}

/// What one pass of [`E2eeClient::ensure_account`] did.
enum Step {
    /// It published something: read again.
    Again,
    /// It wiped the account's state and enrolled a new device.
    Reenrolled,
    Done(AccountStatus),
}

/// Live subscriptions to the rows that change this device's account.
pub struct AccountWatch {
    streams: Vec<SubscriptionStream>,
    /// A change [`Self::take_in`] saw and [`Self::changed`] has not
    /// returned yet.
    taken: bool,
}

impl AccountWatch {
    /// Whether any of the account's rows changed since the last call; the
    /// first call reports the rows already there.
    pub fn changed(&mut self) -> bool {
        self.take_in();
        std::mem::take(&mut self.taken)
    }

    /// Takes in what the streams have now, for the next [`Self::changed`].
    /// Whether that will report a change.
    pub(crate) fn take_in(&mut self) -> bool {
        for stream in &mut self.streams {
            while stream.try_next_event().is_some() {
                self.taken = true;
            }
        }
        self.taken
    }
}

/// The stage `db`'s core last sent (§2.13), `None` before it has, with the
/// stricter stages it was lowered from, oldest first. The core's cut is the
/// newest position it had accepted when the stage began, and the rule
/// holds for rows accepted after it: a record at `cut + 1` on. A lowered
/// stage held through the newest position accepted when it was lowered.
fn core_stage(
    db: &Db,
) -> (
    Option<ClassicalKeys>,
    Vec<jazz_e2ee::protocol::post_quantum::EarlierStage>,
) {
    use jazz::db::EncryptionStage;
    use jazz_e2ee::protocol::post_quantum::EarlierStage;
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
    let stages = db.encryption_stages();
    let earlier = stages.as_ref().map_or_else(Vec::new, |stages| {
        stages
            .earlier
            .iter()
            .map(|earlier| EarlierStage {
                stage: keys(earlier.stage),
                until: after(earlier.through),
            })
            .collect()
    });
    (stages.map(|stages| keys(stages.current)), earlier)
}

#[cfg(test)]
mod tests {
    //! Unit test of which publication errors stop the post-quantum upgrade
    //! for a run: the integration harness cannot make a commit fail with a
    //! storage or network error between the read and the publication.
    use super::*;

    /// Contract: only the core rejecting the write stops the upgrade; a
    /// conflict or a storage, network or protocol failure is retried by a
    /// later read.
    #[test]
    fn only_a_rejected_write_refuses_post_quantum_keys() {
        let error = |code| jazz::db::Error::new(code, "test");
        assert!(refuses_post_quantum(&error(ErrorCode::WriteRejected)));
        for code in [
            ErrorCode::TransactionConflict,
            ErrorCode::Storage,
            ErrorCode::Protocol,
            ErrorCode::Backpressure,
            ErrorCode::NotObserved,
        ] {
            assert!(!refuses_post_quantum(&error(code)), "{code:?}");
        }
        let mut conflict = error(ErrorCode::WriteRejected);
        conflict.reason = Some(jazz::db::Reason::SerializationConflict);
        assert!(!refuses_post_quantum(&conflict));
    }
}
