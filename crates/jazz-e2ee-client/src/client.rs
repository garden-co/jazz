//! The runtime of one account on one device (`E2EE_PROTOCOL.md` §6): it
//! opens the private store, keeps the device, held keys and floors in step
//! with it, and gives the database its hooks.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use futures::lock::Mutex;
use jazz::db::Db;
use jazz::e2ee::{E2eeDeclarations, E2eeHooks};
use jazz::ids::RowUuid;
use jazz::tools::deployment::artifact::system_tables::{
    LATEST_RELEASED_SYSTEM_POLICIES, ROTATE_KEYS_SYSTEM_POLICIES, UnsupportedSystemPolicies,
};
use jazz_e2ee::RandomSource;
use jazz_e2ee::agility::SecretKey;
use jazz_e2ee::protocol::ProtocolError;
use jazz_e2ee::protocol::account::build::LocalDevice;
use jazz_e2ee::protocol::account::{AccountFloor, AccountState};
use jazz_e2ee::protocol::content::HeldSpace;
use jazz_e2ee::protocol::content::local::{
    DeviceSecrets, FLOOR_FORMAT, FloorRecord, FloorVerifier, HELD_CHAIN_FORMAT, HeldChainRecord,
    StoredApproval, StoredDevice, decode_device_document,
};
use jazz_e2ee::protocol::content::store::{
    HeldKeyRecord, Rejected, RejectedRecord, Rejection, SealedKeys, StoreOwner,
};
use jazz_e2ee::protocol::derive;
use jazz_e2ee::protocol::device_account::DeviceAccountIdentity;
use jazz_e2ee::protocol::domain::AppDomain;
use jazz_e2ee::protocol::records::space::SpaceAddress;
use jazz_e2ee::protocol::space::{SpaceChain, VerifiedPrefix};
use jazz_e2ee::registry::Registry;

use crate::account::OwnAccount;
use crate::error::ClientError;
use crate::hooks::{Hooks, plans};
use crate::mechanisms;
use crate::state::{Catalogue, KeyState, Report, Shared};
use crate::store::{PrivateStore, ScopeDocuments, StoreError, Stored};

const DEVICE_DOCUMENT: &str = "device";
const HELD_PREFIX: &str = "held-";
const FLOOR_PREFIX: &str = "floor-";
/// Held-chain records, one per space root (§6.2).
const CHAIN_PREFIX: &str = "chain-";
/// A random marker written anew each time a runtime clears the stored
/// verification ([`E2eeClient::clear_verified_history`]): a runtime that
/// finds it changed since it opened knows verification was cleared, by
/// another runtime of this device too.
const VERIFICATION_DOCUMENT: &str = "verification";
/// Attempts of a save that keeps meeting another writer's save.
const SAVE_ATTEMPTS: usize = 3;

struct DeviceLoad<'a> {
    store: &'a dyn PrivateStore,
    incarnation: u64,
    registry: &'a Registry,
    selected: &'a jazz_e2ee::agility::MechanismConfig,
    domain: &'a AppDomain,
    account_id: &'a str,
    scope: &'a str,
}

/// The rules the server applies to the app's system tables, as this
/// runtime reads them from the app's encryption settings
/// (`systemPolicies`). Each version this runtime knows is named here, and
/// what it does under each is decided here; it opens on no other version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SystemPolicies {
    /// Version 1, the first release's: every key delivery is kept, so this
    /// runtime never deletes one.
    KeepDeliveries,
    /// Version 2: a member may delete a key delivery its recipient has
    /// superseded, so this runtime compacts.
    Compaction,
}

// A new version must be named above before this runtime can open an app on it.
const _: () = assert!(LATEST_RELEASED_SYSTEM_POLICIES == 2);

impl SystemPolicies {
    /// The version the settings name: an error for 0, which is no version,
    /// and an unsupported error for one newer than this runtime knows,
    /// whose rules it cannot follow.
    fn of(version: u32) -> Result<Self, ClientError> {
        match version {
            1 => Ok(Self::KeepDeliveries),
            2 => Ok(Self::Compaction),
            0 => Err(ClientError::Settings(
                "systemPolicies must be a positive integer".to_owned(),
            )),
            newer => Err(ClientError::Unsupported(format!(
                "encryption.systemPolicies: {}",
                UnsupportedSystemPolicies {
                    version: newer,
                    newest: LATEST_RELEASED_SYSTEM_POLICIES,
                }
                .message("client")
            ))),
        }
    }

    /// The version's number, as the settings write it.
    pub(crate) fn number(self) -> u32 {
        match self {
            Self::KeepDeliveries => 1,
            Self::Compaction => 2,
        }
    }

    /// Whether members may delete a superseded key delivery.
    pub(crate) fn compacts(self) -> bool {
        matches!(self, Self::Compaction)
    }

    /// Whether an account may write a `rotate-keys` successor, which moves
    /// its key to post-quantum keys (protocol §2.13).
    pub(crate) fn rotates_keys(self) -> bool {
        self.number() >= ROTATE_KEYS_SYSTEM_POLICIES
    }
}

/// What a runtime opens with.
pub struct ClientConfig<'a> {
    pub store: Rc<dyn PrivateStore>,
    /// The application's encryption declarations, as the database opens
    /// with them.
    pub declarations: E2eeDeclarations,
    /// The signed-in account.
    pub account_id: String,
    /// Every mechanism this build includes (`Registry::builtin()`, or one
    /// with custom mechanisms); the application's allow-list restricts it.
    pub registry: Registry,
    /// The operating system's random source outside tests.
    pub random: Box<dyn RandomSource>,
    /// The device-account secret, when available. Opening derives the signing
    /// identity and the ID of the recovery root that must stay active (§2.9).
    pub device_account: Option<&'a derive::RecoverySecret>,
}

/// One held-key document as last read or written.
#[derive(Default)]
struct HeldDocumentState {
    /// The store's revision of the document, `None` before it exists.
    revision: Option<u64>,
    /// Whether the document at `revision` stores exactly what memory holds
    /// of this root (after a clean open, or a save memory still matches):
    /// a keep that changes nothing then writes nothing.
    confirmed: bool,
    /// The document's own removal counter (§6.4).
    removals: u64,
    /// Records skipped as unsupported, carried over unchanged (§6.2).
    carried: Vec<HeldKeyRecord>,
    /// The checked lineage when no key of the document loaded.
    lineage: Option<HeldSpace>,
    /// The key records last read or written, reused by the next rewrite
    /// for keys that did not change.
    sealed: SealedKeys,
}

/// One held-chain record as last read or written.
#[derive(Default)]
struct ChainDocumentState {
    /// The store's revision of the document, `None` before it exists.
    revision: Option<u64>,
    /// The record the store holds; `None` when there is none, or it failed
    /// its checks and is written over.
    record: Option<HeldChainRecord>,
    /// The record's prefix, once checked against the held lineage.
    prefix: Option<VerifiedPrefix>,
}

#[derive(Default)]
struct Documents {
    held: BTreeMap<String, HeldDocumentState>,
    floors: BTreeMap<String, (Option<AccountFloor>, u64)>,
    /// Held-chain records by root ID.
    chains: BTreeMap<String, ChainDocumentState>,
    /// Documents of a format this runtime does not read: never written.
    unrecognised: BTreeSet<String>,
    /// Verification was cleared this session, by this runtime or another
    /// one of this device ([`E2eeClient::clear_verified_history`]):
    /// held-key documents are saved without their authenticator, so the
    /// next load checks every record again.
    unattested: bool,
    /// The verification marker as this runtime last read or wrote it
    /// ([`VERIFICATION_DOCUMENT`]).
    verification: Option<Vec<u8>>,
}

/// A space whose root a write stored, and its members other than this
/// account: their row IDs and accounts.
#[derive(Debug, Clone)]
pub struct RootMembers {
    pub space: jazz_e2ee::protocol::records::space::SpaceAddress,
    pub members: Vec<(RowUuid, String)>,
}

/// The encryption runtime of one account on this device.
pub struct E2eeClient {
    pub(crate) shared: Rc<Shared>,
    hooks: Rc<Hooks>,
    store: Rc<dyn PrivateStore>,
    scope: String,
    /// The app's system policies version, checked at open.
    system_policies: SystemPolicies,
    /// The scope's incarnation this runtime writes into: a save after the
    /// scope was wiped elsewhere fails, and closes the runtime. Re-enrolment
    /// moves it to a new incarnation.
    incarnation: Cell<u64>,
    pub(crate) device_account: RefCell<Option<DeviceAccountIdentity>>,
    pub(crate) account_secret_root_id: Option<String>,
    /// The account as this device last verified it.
    pub(crate) account: RefCell<Option<OwnAccount>>,
    /// The read [`Self::account`] was verified from, while it is the
    /// account's: what a check that writes nothing may run on instead of a
    /// read of its own (`as_verified` in the account module).
    pub(crate) verified_read: RefCell<Option<Rc<crate::account::AccountRead>>>,
    /// The read the last verification found this device awaiting approval
    /// in, until the next verification: what the automatic recovery that
    /// follows that verification may run on instead of a read of its own
    /// ([`Self::take_awaiting_read`]).
    pub(crate) awaiting_read: RefCell<Option<Rc<crate::account::AccountRead>>>,
    /// The spaces whose stored creations this run reconciled.
    pub(crate) reconciled: RefCell<BTreeSet<jazz_e2ee::protocol::records::space::SpaceAddress>>,
    /// Whether the core refused this device's post-quantum keys or a
    /// rotation to them in this run: not tried again until the next run.
    pub(crate) post_quantum_refused: Cell<bool>,
    /// Every store write and the wipe run under this lock, so a wipe waits
    /// for writes in flight and no write follows it (§6.4).
    documents: Mutex<Documents>,
}

/// The runtime's random source, borrowed only for each fill, so that it
/// is never held across an await.
pub(crate) struct SharedRandom<'a>(pub(crate) &'a RefCell<Box<dyn RandomSource>>);

impl RandomSource for SharedRandom<'_> {
    fn fill(&mut self, dest: &mut [u8]) -> jazz_e2ee::Result<()> {
        self.0.borrow_mut().fill(dest)
    }
}

/// The `format` a stored record names, if it is a JSON object with one.
fn floor_format(bytes: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    Some(value.get("format")?.as_str()?.to_owned())
}

/// Saves retry when another writer changed the document first.
fn retry_save<T>(result: Result<T, StoreError>) -> Result<Option<T>, StoreError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(StoreError::Conflict) => Ok(None),
        Err(error) => Err(error),
    }
}

fn rejection(record: &Rejected) -> String {
    match &record.record {
        RejectedRecord::Lineage => format!("lineage: {:?}", record.reason),
        RejectedRecord::Key { index, .. } => format!("key {index}: {:?}", record.reason),
    }
}

/// The local check of a stored device (§2.1): its mechanisms are allowed,
/// and its key pairs seal and open, sign and verify.
fn check_device(
    registry: &Registry,
    device: &LocalDevice,
    scope: &str,
    random: &mut dyn RandomSource,
) -> Result<(), ClientError> {
    let unsupported = |_| {
        ClientError::Unsupported(
            "the stored device's mechanisms are not allowed by this application".to_owned(),
        )
    };
    let bytes = derive::local_device_check(scope);
    let sealer = registry
        .key_sealer(device.sealing.public.mechanism.as_mechanism())
        .map_err(unsupported)?;
    let signer = registry
        .signer(device.signing.public.mechanism.as_mechanism())
        .map_err(unsupported)?;
    let mut probe = [0u8; 32];
    random.fill(&mut probe)?;
    let sealed = sealer.seal(&device.sealing.public, &bytes, &probe, random)?;
    let opened = match registry.open_sealed(std::slice::from_ref(&device.sealing), &bytes, &sealed)
    {
        Ok(key) => *key == probe,
        Err(jazz_e2ee::Error::InvalidCiphertext) => false,
        Err(error) => return Err(error.into()),
    };
    let signature = signer.sign(&device.signing, &bytes)?;
    let verified = registry.verify(&device.signing.public, &bytes, &signature)?;
    if !opened || !verified {
        return Err(ClientError::Protocol(ProtocolError::InvalidRecord(
            "the stored device does not pass its local check",
        )));
    }
    Ok(())
}

impl E2eeClient {
    /// Opens the runtime: checks the declarations and settings (a system
    /// policies version newer than this runtime knows is
    /// [`ClientError::Unsupported`]), loads the
    /// device (generating and storing one on first use, §2.1), the held
    /// keys and the floors of the account's scope. A record that fails its
    /// checks is skipped and reported ([`E2eeClient::on_report`]); a
    /// document of a format this runtime does not read fails the open if
    /// it is the device document, and is otherwise reported and never
    /// overwritten. A store or provider failure fails the open.
    pub async fn open(config: ClientConfig<'_>) -> Result<Self, ClientError> {
        let ClientConfig {
            store,
            declarations,
            account_id,
            registry: host,
            random,
            device_account,
        } = config;
        let system_policies = SystemPolicies::of(declarations.settings.system_policies)?;
        let plans = plans(&declarations)?;
        let (registry, selected) =
            mechanisms::configure(&host, declarations.settings.mechanisms.as_ref())?;
        let environment =
            (!declarations.environment.is_empty()).then_some(declarations.environment.as_str());
        let domain = AppDomain::new(
            &declarations.app_id.as_object_id().uuid().to_string(),
            environment,
        )?;
        let application = domain.account(&account_id)?;
        // Device accounts cannot reset, so their recovery root is in generation 0.
        let (identity, account_secret_root_id) = match device_account {
            Some(secret) => {
                let identity = DeviceAccountIdentity::from_secret(secret)?;
                let root_id = if identity.account_id(&domain).as_deref() == Some(&account_id) {
                    Some(derive::RecoveryKeys::derive(secret, &application, 0)?.root_id)
                } else {
                    None
                };
                (Some(identity), root_id)
            }
            None => (None, None),
        };
        let scope = application.as_str().to_owned();
        // A wipe that lands while the scope opens deletes it under this
        // runtime: open the new scope and load again.
        let mut opened = None;
        let random = RefCell::new(random);
        for _ in 0..SAVE_ATTEMPTS {
            let incarnation = store.open_scope(&scope).await?;
            let mut bulk = match store.load_all(&scope, incarnation) {
                Some(read) => match read.await {
                    Ok(documents) => Some(documents),
                    Err(StoreError::Wiped) => continue,
                    Err(error) => return Err(error.into()),
                },
                None => None,
            };
            let initial_device = bulk.as_mut().map(|documents| {
                documents
                    .iter()
                    .position(|(name, _)| name == DEVICE_DOCUMENT)
                    .map(|index| documents.remove(index).1)
            });
            match Self::load_device(
                DeviceLoad {
                    store: &*store,
                    incarnation,
                    registry: &registry,
                    selected: &selected,
                    domain: &domain,
                    account_id: &account_id,
                    scope: &scope,
                },
                initial_device,
                &mut SharedRandom(&random),
            )
            .await
            {
                Ok(device) => {
                    opened = Some((incarnation, device, bulk));
                    break;
                }
                Err(ClientError::Closed) => continue,
                Err(error) => return Err(error),
            }
        }
        let (incarnation, device, bulk) = opened.ok_or(ClientError::Store(StoreError::Wiped))?;
        let shared = Rc::new(Shared::new(
            registry,
            selected,
            domain,
            account_id,
            plans,
            device,
            random.into_inner(),
        ));
        let client = Self {
            hooks: Rc::new(Hooks {
                declarations,
                shared: shared.clone(),
            }),
            shared,
            store,
            scope,
            system_policies,
            incarnation: Cell::new(incarnation),
            device_account: identity.into(),
            account_secret_root_id,
            account: RefCell::new(None),
            verified_read: RefCell::new(None),
            awaiting_read: RefCell::new(None),
            reconciled: Default::default(),
            post_quantum_refused: Cell::new(false),
            documents: Mutex::new(Documents::default()),
        };
        client.load_documents(bulk).await?;
        Ok(client)
    }

    async fn load_device(
        load: DeviceLoad<'_>,
        mut initial: Option<Option<Stored>>,
        random: &mut dyn RandomSource,
    ) -> Result<LocalDevice, ClientError> {
        let DeviceLoad {
            store,
            incarnation,
            registry,
            selected,
            domain,
            account_id,
            scope,
        } = load;
        let unrecognised = || ClientError::UnrecognisedDocument(DEVICE_DOCUMENT.to_owned());
        for _ in 0..SAVE_ATTEMPTS {
            let stored = match initial.take() {
                Some(stored) => stored,
                None => store.load(scope, DEVICE_DOCUMENT).await?,
            };
            let expected = match &stored {
                None => None,
                Some(stored) => {
                    match decode_device_document(&stored.bytes).map_err(|_| unrecognised())? {
                        Some(device) if device.scope == scope => {
                            let secrets = DeviceSecrets {
                                sealing: SecretKey(
                                    store.unprotect(&device.protected_sealing_key).await?,
                                ),
                                signing: SecretKey(
                                    store.unprotect(&device.protected_signing_key).await?,
                                ),
                                approval_nonce: match &device.approval {
                                    StoredApproval::Unspent { protected_nonce } => {
                                        Some(store.unprotect(protected_nonce).await?)
                                    }
                                    StoredApproval::Spent => None,
                                },
                            };
                            let device = device.into_local(secrets)?.allowed_by(registry);
                            check_device(registry, &device, scope, random)?;
                            return Ok(device);
                        }
                        Some(_) => return Err(unrecognised()),
                        None => Some(stored.revision),
                    }
                }
            };
            let suite = registry.select(selected)?;
            let device =
                LocalDevice::generate(&suite, registry, &domain.account(account_id)?, random)?;
            let nonce = device
                .approval_nonce
                .as_ref()
                .expect("a new device has its approval nonce");
            let document = StoredDevice {
                scope: scope.to_owned(),
                id: device.id.clone(),
                sealing: device.sealing.public.clone(),
                protected_sealing_key: store.protect(device.sealing.secret.as_bytes()).await?,
                signing: device.signing.public.clone(),
                protected_signing_key: store.protect(device.signing.secret.as_bytes()).await?,
                approval_commitment: device.approval_commitment,
                approval: StoredApproval::Unspent {
                    protected_nonce: store.protect(&nonce.0[..]).await?,
                },
            }
            .encode_document()?;
            match retry_save(
                store
                    .save(scope, incarnation, DEVICE_DOCUMENT, &document, expected)
                    .await,
            ) {
                Ok(Some(_)) => return Ok(device),
                Ok(None) => continue,
                // Another writer stored a device first: the store keeps one
                // device per scope, so load that one.
                Err(StoreError::Wiped) => return Err(ClientError::Closed),
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    fn owner_of<'a>(shared: &'a Shared, device: &'a LocalDevice) -> StoreOwner<'a> {
        StoreOwner {
            registry: &shared.registry,
            domain: &shared.domain,
            account_id: &shared.account_id,
            device,
        }
    }

    async fn load_documents(&self, bulk: Option<ScopeDocuments>) -> Result<(), ClientError> {
        let mut documents = self.documents.lock().await;
        let mut floor_verifier = None;
        if let Some(bulk) = bulk {
            for (name, stored) in bulk {
                self.accept_document(&mut documents, &name, stored, &mut floor_verifier)
                    .await?;
            }
            return Ok(());
        }
        let names = self.store.list(&self.scope).await?;
        // The verification marker, if listed, before the held-key
        // documents: one read during a reset in another runtime pairs them
        // with the marker from before it, which that reset changes again
        // once they are cleared. One not listed is written by any reset
        // after the listing, and found changed before a save.
        if names.iter().any(|name| name == VERIFICATION_DOCUMENT)
            && let Some(stored) = self.store.load(&self.scope, VERIFICATION_DOCUMENT).await?
        {
            documents.verification = Some(stored.bytes);
        }
        for name in names {
            if (name.starts_with(HELD_PREFIX)
                || name.starts_with(FLOOR_PREFIX)
                || name.starts_with(CHAIN_PREFIX)
                || name == crate::merges::ANNOTATIONS_DOCUMENT)
                && let Some(stored) = self.store.load(&self.scope, &name).await?
            {
                self.accept_document(&mut documents, &name, stored, &mut floor_verifier)
                    .await?;
            }
        }
        Ok(())
    }

    /// Loads the held-key documents the store has and this runtime does not
    /// know. Returns their spaces.
    pub(crate) async fn load_added_keys(&self) -> Result<BTreeSet<SpaceAddress>, ClientError> {
        let mut documents = self.documents.lock().await;
        let mut added = BTreeSet::new();
        for name in self.store.list(&self.scope).await? {
            let Some(root_id) = name.strip_prefix(HELD_PREFIX) else {
                continue;
            };
            if documents.held.contains_key(root_id) || documents.unrecognised.contains(&name) {
                continue;
            }
            let Some(stored) = self.store.load(&self.scope, &name).await? else {
                continue;
            };
            self.accept_document(&mut documents, &name, stored, &mut None)
                .await?;
            if let Some(space) = self.shared.keys.borrow().held.space(root_id) {
                added.insert(space.address().clone());
            }
        }
        Ok(added)
    }

    async fn accept_document<'a>(
        &'a self,
        documents: &mut Documents,
        name: &str,
        stored: Stored,
        floor_verifier: &mut Option<FloorVerifier<'a>>,
    ) -> Result<(), ClientError> {
        if let Some(root_id) = name.strip_prefix(HELD_PREFIX) {
            if let Some(space) = self
                .read_held(documents, name, root_id, stored, true)
                .await?
            {
                self.shared.keys.borrow_mut().held.hold(space)?;
            }
        } else if let Some(account_id) = name.strip_prefix(FLOOR_PREFIX) {
            self.load_floor(documents, name, account_id, stored, floor_verifier)?;
        } else if let Some(root_id) = name.strip_prefix(CHAIN_PREFIX) {
            self.read_chain_record(documents, name, root_id, stored);
        } else if name == VERIFICATION_DOCUMENT {
            documents.verification = Some(stored.bytes);
        } else if name == crate::merges::ANNOTATIONS_DOCUMENT {
            // Read with the rest at open; given to the database by
            // `restore_merge_annotations`, with no store call of its own.
            let bytes = self.store.unprotect(&stored.bytes).await?;
            match crate::merges::decode_annotations(&bytes) {
                Some(merges) => self.shared.merges.borrow_mut().restored = merges,
                None => self.skipped(name, "not a merge-annotations document"),
            }
        }
        Ok(())
    }

    /// Decodes a held-chain record; it is checked against the held lineage
    /// when first needed. One that names another format is a newer
    /// runtime's: it is never written over. One that does not decode and
    /// names no other format (damaged, not JSON, no format) is skipped and
    /// reported, and written over by the next record (§6.2).
    fn read_chain_record(
        &self,
        documents: &mut Documents,
        name: &str,
        root_id: &str,
        stored: Stored,
    ) {
        let record = match HeldChainRecord::decode(&stored.bytes) {
            Ok(record) => Some(record),
            Err(_)
                if floor_format(&stored.bytes).is_none_or(|format| format == HELD_CHAIN_FORMAT) =>
            {
                self.skipped(name, "a held-chain record that does not decode");
                None
            }
            Err(_) => {
                documents.unrecognised.insert(name.to_owned());
                self.skipped(
                    name,
                    "a held-chain record of a format this runtime does not read",
                );
                None
            }
        };
        documents.chains.insert(
            root_id.to_owned(),
            ChainDocumentState {
                revision: Some(stored.revision),
                record,
                prefix: None,
            },
        );
    }

    /// The prefix `state`'s record holds, checked against the held lineage
    /// of `root_id` once. `None` when there is no record, the root is not
    /// held, or the record is deeper than the lineage (another runtime of
    /// this device verified more: kept, and checked again later). A record
    /// that fails any other check is reported and written over later.
    fn checked_prefix(
        &self,
        state: &mut ChainDocumentState,
        root_id: &str,
    ) -> Result<Option<VerifiedPrefix>, ClientError> {
        if state.prefix.is_none()
            && let Some(record) = &state.record
        {
            let checked = {
                let keys = self.shared.keys.borrow();
                let Some(space) = keys.held.space(root_id) else {
                    return Ok(None);
                };
                let device = self.shared.device()?;
                Self::owner_of(&self.shared, &device).load_held_chain(
                    record,
                    space.root(),
                    space.successors(),
                )?
            };
            match checked {
                Ok(prefix) => state.prefix = Some(prefix),
                Err(Rejection::Depth) => {}
                Err(reason) => {
                    state.record = None;
                    self.skipped(&format!("{CHAIN_PREFIX}{root_id}"), format!("{reason:?}"));
                }
            }
        }
        Ok(state.prefix.clone())
    }

    /// The prefix of `address`'s chain this device recorded under a root
    /// of the address it holds, if any (§3.3, "Resuming from a verified
    /// prefix").
    pub(crate) async fn verified_prefix(
        &self,
        address: &SpaceAddress,
    ) -> Result<Option<VerifiedPrefix>, ClientError> {
        let mut documents = self.documents.lock().await;
        let roots: Vec<String> = self
            .shared
            .keys
            .borrow()
            .held
            .roots_of(address)
            .iter()
            .map(|space| space.root_id().to_owned())
            .collect();
        for root_id in roots {
            if let Some(state) = documents.chains.get_mut(&root_id)
                && let Some(prefix) = self.checked_prefix(state, &root_id)?
            {
                return Ok(Some(prefix));
            }
        }
        Ok(None)
    }

    /// [`Self::record_verified`], storing the record best effort: one the
    /// store does not take (a failed save, or saves that keep meeting
    /// another writer's) is reported as a skipped `chain-<root>` record and
    /// fails nothing, as the record only spares later reads work. Every
    /// other failure is the caller's, and a wipe it notices closes the
    /// runtime.
    pub(crate) async fn record_verified_best_effort(
        &self,
        db: &jazz::db::Db,
        chain: &SpaceChain,
    ) -> Result<(), ClientError> {
        match self.record_verified(db, chain).await {
            Err(ClientError::Store(error)) if error != StoreError::Wiped => {
                self.skipped(
                    &format!("{CHAIN_PREFIX}{}", chain.root.row.id),
                    format!("the held-chain record was not stored: {error}"),
                );
                Ok(())
            }
            Err(ClientError::Store(StoreError::Wiped)) => Err(self.close()),
            outcome => outcome,
        }
    }

    /// Records how far this device verified `chain`: as deep as the held
    /// lineage of its root that the chain shows (§6.2). Written only when
    /// deeper than the record kept, or as deep when that record names other
    /// signing mechanisms or stages: never over a deeper record of this
    /// device. Nothing is written while `db`'s core has not sent its stage,
    /// or when the stages the chain was checked under are not the core's
    /// now.
    pub(crate) async fn record_verified(
        &self,
        db: &jazz::db::Db,
        chain: &SpaceChain,
    ) -> Result<(), ClientError> {
        if !self.stage_settled(db, chain.stage()) {
            return Ok(());
        }
        let root_id = &chain.root.row.id;
        let depth = {
            let keys = self.shared.keys.borrow();
            let Some(held) = keys.held.space(root_id) else {
                return Ok(());
            };
            if *held.root() != chain.root.row {
                return Ok(());
            }
            held.successors()
                .iter()
                .zip(&chain.versions[1..])
                .take_while(|(held, version)| {
                    version
                        .successor
                        .as_ref()
                        .is_some_and(|successor| successor.row == **held)
                })
                .count()
        };
        let Some(prefix) = chain.verified_prefix(depth) else {
            return Ok(());
        };
        let name = format!("{CHAIN_PREFIX}{root_id}");
        let mut documents = self.documents.lock().await;
        for _ in 0..SAVE_ATTEMPTS {
            self.ensure_open()?;
            if documents.unrecognised.contains(&name) {
                return Ok(());
            }
            let state = documents.chains.entry(root_id.clone()).or_default();
            let kept = self.checked_prefix(state, root_id)?;
            // A record that is kept but not checked is deeper than the lineage.
            let deeper = match &kept {
                None => state.record.is_some(),
                Some(kept) => {
                    kept.depth() > depth
                        || (kept.depth() == depth
                            && kept.signing_mechanisms() == prefix.signing_mechanisms()
                            && kept.stage() == prefix.stage())
                }
            };
            if deeper {
                return Ok(());
            }
            #[cfg(any(test, feature = "testing"))]
            if self.shared.member_watch.borrow().fail_record_seals {
                return Err(ProtocolError::InvalidRecord("a record the test does not seal").into());
            }
            let record = {
                let device = self.shared.device()?;
                Self::owner_of(&self.shared, &device).seal_held_chain(&prefix)?
            };
            let saved = self
                .store
                .save(
                    &self.scope,
                    self.incarnation.get(),
                    &name,
                    &record.encode()?,
                    state.revision,
                )
                .await;
            match retry_save(saved) {
                Ok(Some(revision)) => {
                    self.ensure_open()?;
                    *state = ChainDocumentState {
                        revision: Some(revision),
                        record: Some(record),
                        prefix: Some(prefix),
                    };
                    #[cfg(any(test, feature = "testing"))]
                    {
                        self.shared
                            .member_watch
                            .borrow_mut()
                            .chain_read_counts
                            .records_written += 1;
                    }
                    return Ok(());
                }
                // Another runtime saved a record of this root: decide again.
                Ok(None) => {
                    documents.chains.remove(root_id);
                    if let Some(stored) = self.store.load(&self.scope, &name).await? {
                        self.read_chain_record(&mut documents, &name, root_id, stored);
                    }
                }
                Err(StoreError::Wiped) => return Err(self.close()),
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    fn skipped(&self, document: &str, reason: impl Into<String>) {
        self.shared.report(Report::SkippedRecord {
            document: document.to_owned(),
            reason: reason.into(),
        });
    }

    /// Reads one held-key document: records its state and returns the keys
    /// that passed their checks, for the caller to hold.
    async fn read_held(
        &self,
        documents: &mut Documents,
        name: &str,
        root_id: &str,
        stored: Stored,
        advance_verification: bool,
    ) -> Result<Option<HeldSpace>, ClientError> {
        let loaded = {
            let device = self.shared.device()?;
            Self::owner_of(&self.shared, &device).load_stored_document(&stored.bytes)?
        };
        let Some(loaded) = loaded else {
            documents.unrecognised.insert(name.to_owned());
            self.skipped(
                name,
                "a held-key document of a format this runtime does not read",
            );
            return Ok(None);
        };
        for rejected in &loaded.rejected {
            self.skipped(name, rejection(rejected));
        }
        // At open, memory then holds what loaded: the document stores it
        // when nothing was skipped and any verification advance was saved.
        let mut confirmed = advance_verification
            && loaded.rejected.is_empty()
            && self.shared.keys.borrow().held.space(root_id).is_none();
        let mut state = HeldDocumentState {
            revision: Some(stored.revision),
            confirmed: false,
            removals: loaded.revision,
            carried: loaded.unsupported,
            lineage: None,
            sealed: loaded.sealed,
        };
        if advance_verification
            && let Some(bytes) = loaded.updated_document
            && loaded
                .space
                .as_ref()
                .is_some_and(|space| space.root_id() == root_id)
        {
            match self
                .store
                .save(
                    &self.scope,
                    self.incarnation.get(),
                    name,
                    &bytes,
                    Some(stored.revision),
                )
                .await
            {
                Ok(revision) => state.revision = Some(revision),
                Err(StoreError::Wiped) => return Err(self.close()),
                Err(_) => confirmed = false,
            }
        }
        let space = match loaded.space {
            Some(space) if space.is_empty() => {
                state.lineage = (space.root_id() == root_id).then_some(space);
                None
            }
            Some(space) if space.root_id() != root_id => {
                self.skipped(name, "the document holds another root's keys");
                state.carried.clear();
                None
            }
            space => space,
        };
        state.confirmed = confirmed && space.is_some();
        documents.held.insert(root_id.to_owned(), state);
        Ok(space)
    }

    /// Loads one floor record.
    fn load_floor<'a>(
        &'a self,
        documents: &mut Documents,
        name: &str,
        account_id: &str,
        stored: Stored,
        verifier: &mut Option<FloorVerifier<'a>>,
    ) -> Result<(), ClientError> {
        let floor = match FloorRecord::decode(&stored.bytes) {
            Ok(record) => {
                let device = self.shared.device()?;
                let verifier = match verifier {
                    Some(verifier) => verifier,
                    none => none.insert(FloorVerifier::new(
                        &self.shared.registry,
                        &self.shared.domain,
                        &self.shared.account_id,
                        &device,
                    )?),
                };
                match verifier.load_floor(account_id, &record)? {
                    Ok(floor) => Some(floor),
                    Err(reason) => {
                        self.skipped(name, format!("{reason:?}"));
                        None
                    }
                }
            }
            // A record of this format that does not decode is damaged and
            // may be replaced; anything else is of a format this runtime
            // does not read, refused and never overwritten (§6.1).
            //
            // Replacing it does not fail open. A floor guards against an
            // older account state, not against whoever can write this
            // store: that writer could as well delete the record, and a
            // damaged one carries no state this device signed, so it is
            // treated as absent (§6.3a: skipped and reported, protection
            // restarting at the next verified state, §8). Refusing to
            // advance instead would block the account's floor for good,
            // until a wipe.
            Err(_) if floor_format(&stored.bytes).as_deref() == Some(FLOOR_FORMAT) => {
                self.skipped(name, "a floor record that does not decode");
                None
            }
            Err(_) => {
                documents.unrecognised.insert(name.to_owned());
                self.skipped(
                    name,
                    "a floor record of a format this runtime does not read",
                );
                None
            }
        };
        documents
            .floors
            .insert(account_id.to_owned(), (floor, stored.revision));
        Ok(())
    }

    /// Whether the application allows account resets (its encryption
    /// settings).
    pub(crate) fn allow_account_reset(&self) -> bool {
        self.hooks.declarations.settings.allow_account_reset
    }

    /// The app's system policies version (its encryption settings'
    /// `systemPolicies`), as checked at open.
    pub(crate) fn system_policies(&self) -> SystemPolicies {
        self.system_policies
    }

    /// Whether the app's system policies let members delete a superseded
    /// key delivery, so this client compacts.
    pub(crate) fn compaction_allowed(&self) -> bool {
        self.system_policies.compacts()
    }

    /// The hooks to open the account's database with
    /// (`DbConfig::with_e2ee`).
    pub fn hooks(&self) -> Rc<dyn E2eeHooks> {
        self.hooks.clone()
    }

    /// Learns the catalogue identities the cell contexts name from `db`
    /// (protocol §4.1). `false` while the database has not observed them:
    /// until then encrypted tables can be neither read nor written, so a
    /// client that has never synced cannot encrypt or decrypt.
    pub async fn prepare(&self, db: &Db) -> Result<bool, ClientError> {
        // No feature this Jazz ships needs system tables after the first
        // release's; only the test fixture's later table reads which ones
        // the app's schema has.
        #[cfg(any(test, feature = "testing"))]
        self.shared.system_tables.set(
            jazz::tools::deployment::artifact::system_tables::system_tables_version(
                db.current_schema().public_schema(),
            )
            .ok()
            .flatten(),
        );
        // A refused creation is found among the refusals the store keeps.
        db.track_upstream_rejections();
        let catalogue = Catalogue::resolve(db, &self.shared.plans).await?;
        let known = catalogue.is_some();
        if known {
            self.shared.keys.borrow_mut().catalogue = catalogue;
        }
        Ok(known)
    }

    /// The system tables version of the app's schema, as
    /// [`E2eeClient::prepare`] last read it: `None` before then, or when the
    /// schema has no system tables of a version this Jazz knows.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn system_tables_version(&self) -> Option<usize> {
        self.shared.system_tables.get()
    }

    /// How many rows the test fixture's system table holds: a stand-in for
    /// a feature that needs a later system tables version than the first.
    /// It reads only a table the app's schema has: on an earlier version it
    /// reports [`ClientError::Unsupported`] and touches nothing. System
    /// tables that match no version this Jazz knows count as none.
    #[doc(hidden)]
    #[cfg(feature = "testing")]
    pub async fn test_events(&self, db: &Db) -> Result<usize, ClientError> {
        use jazz::tools::deployment::artifact::system_tables::{
            TEST_EVENTS, test_fixture_system_tables_version,
        };
        let version = test_fixture_system_tables_version();
        match self.system_tables_version() {
            Some(have) if have >= version => {}
            have => {
                return Err(ClientError::Unsupported(format!(
                    "reading test events needs Jazz's system tables version {version}, but this \
                     app's schema has {}: move the app to a newer version with `migrations create`",
                    have.map_or("none this Jazz knows".to_owned(), |have| format!(
                        "version {have}"
                    ))
                )));
            }
        }
        let query = db.prepare_query(&jazz::query::Query::from(TEST_EVENTS))?;
        let read = jazz::db::ReadOpts::for_read_tier(jazz::db::ReadTier::LocalOnly);
        Ok(db.all(&query, read).await?.len())
    }

    /// The host reports the link's state from here, without a change to
    /// it: a host that took the connection for up at its start and tells
    /// only when it goes down. Like [`Self::set_online`], it lets the
    /// delivery pass's reads wait for the server, which the offline notice
    /// ends; whether the client is online is left as it is.
    #[doc(hidden)]
    pub fn note_link_reported(&self) {
        self.shared.keys.borrow_mut().link_reported = true;
    }

    /// Whether the client is online: offline, equality queries compute no
    /// tokens and match every row of the space instead (protocol §4.5).
    pub fn set_online(&self, online: bool) {
        let mut keys = self.shared.keys.borrow_mut();
        if online && !keys.online {
            self.shared
                .member_watch
                .borrow_mut()
                .invalidate_rotation_checks(&mut keys);
        }
        if online != keys.online {
            let mut uploads = self.shared.uploads.borrow_mut();
            uploads.forget_shared(None);
            uploads.link_changed();
        }
        keys.online = online;
        keys.link_reported = true;
        drop(keys);
        if !online {
            for (_, waiter) in self.shared.offline_waiters.take() {
                waiter.wake();
            }
        }
    }

    /// Runs `work`, a step that waits for the authority, unless this client
    /// is told it is offline first ([`Self::set_online`]): then `work` is
    /// dropped (a serializable transaction it holds is abandoned) and the
    /// outcome is the error of a step that started offline. The core keeps
    /// such a wait for the next upstream, however long that takes, and the
    /// runtime's loop, which answers the app's calls, must not wait with it.
    pub(crate) async fn while_online<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, ClientError>>,
    ) -> Result<T, ClientError> {
        let work = std::pin::pin!(work);
        let offline = std::pin::pin!(self.until_offline());
        match futures::future::select(work, offline).await {
            futures::future::Either::Left((outcome, _)) => outcome,
            futures::future::Either::Right(((), _)) => Err(crate::spaces::offline()),
        }
    }

    /// [`Self::while_online`] for a step that runs whatever this client was
    /// told about the link (the runtime loop's account steps): raced only
    /// when the client counts as online as it starts, so going offline
    /// during its wait ends it. One that starts while the client counts as
    /// offline (a host that never says) runs as before.
    pub(crate) async fn while_still_online<T>(
        &self,
        work: impl std::future::Future<Output = Result<T, ClientError>>,
    ) -> Result<T, ClientError> {
        if self.shared.keys.borrow().online {
            self.while_online(work).await
        } else {
            work.await
        }
    }

    /// Settles once this client is told it is offline, at once if it is.
    pub(crate) fn until_offline(&self) -> impl std::future::Future<Output = ()> + '_ {
        UntilOffline {
            client: self,
            id: None,
        }
    }

    /// The key delivery to the accounts the member rows `rows` of this
    /// client's writes added, once each settled (protocol §3.4): what a
    /// write's wait at the global tier waits for after its rows. Call
    /// [`E2eeClient::hurry_member_deliveries`] first. A row this client has
    /// no outcome for (it added no account) answers `None` at once; every
    /// waiter reads the outcome, which stays readable. A wait dropped
    /// before its answer (it timed out) leaves the rows to the spaces'
    /// passes once nobody waits for them. Closing the client settles
    /// every row still waited for.
    pub async fn member_deliveries(
        &self,
        rows: &[RowUuid],
    ) -> Vec<(RowUuid, Option<crate::state::MemberDelivery>)> {
        /// Ends the waits still open when dropped.
        struct Waits<'a> {
            shared: &'a crate::state::Shared,
            open: Vec<RowUuid>,
        }
        impl Drop for Waits<'_> {
            fn drop(&mut self) {
                let mut added = self.shared.added_members.borrow_mut();
                for row in self.open.drain(..) {
                    added.end_wait(row);
                }
            }
        }
        let started: Vec<(RowUuid, Option<u64>)> = {
            let mut added = self.shared.added_members.borrow_mut();
            rows.iter()
                .map(|row| (*row, added.begin_wait(*row)))
                .collect()
        };
        let mut waits = Waits {
            shared: &self.shared,
            open: started
                .iter()
                .filter(|(_, at)| at.is_some())
                .map(|(row, _)| *row)
                .collect(),
        };
        let mut answered: BTreeMap<RowUuid, Option<crate::state::MemberDelivery>> = BTreeMap::new();
        std::future::poll_fn(|context| {
            let mut added = self.shared.added_members.borrow_mut();
            for (row, at) in &started {
                if answered.contains_key(row) {
                    continue;
                }
                if let Some(outcome) = added.answer(*row, *at) {
                    answered.insert(*row, outcome);
                    if let Some(index) = waits.open.iter().position(|open| open == row) {
                        waits.open.swap_remove(index);
                        added.end_wait(*row);
                    }
                }
            }
            if answered.len() == started.len() {
                std::task::Poll::Ready(())
            } else {
                added.wait(context.waker());
                std::task::Poll::Pending
            }
        })
        .await;
        rows.iter()
            .map(|row| (*row, answered.get(row).cloned().flatten()))
            .collect()
    }

    /// For each of `rows` whose write, in transaction `tx`, stored its
    /// space's root, the space and its members other than this account,
    /// from the local store. A wait for such a write waits for the key
    /// delivery to each of them, as for members its write added; they are
    /// taken in as such.
    ///
    /// A row's mark answers only for the transaction that stored the root
    /// (`tx` is the root's `$transactionId`): a later write of the row has
    /// nothing to wait for, and a later write does not take the wait away
    /// from the first. Without `tx`, no row has members to wait for.
    pub async fn root_members(
        &self,
        db: &Db,
        rows: &[RowUuid],
        tx: Option<&str>,
    ) -> Result<BTreeMap<RowUuid, RootMembers>, ClientError> {
        let mut found = BTreeMap::new();
        let Some(tx) = tx else {
            return Ok(found);
        };
        for row in rows {
            let Some(root) = self.shared.added_members.borrow().root_of(*row) else {
                continue;
            };
            let waits = if root.alone {
                root.tx.as_deref() == Some(tx)
            } else {
                Self::stored_in(db, &root.root_id, tx).await?
            };
            if !waits {
                continue;
            }
            let members = crate::spaces::local_members(db, &root.space).await?;
            let bound = self.shared.member_queue_bound();
            let mut listed = Vec::new();
            for member in &members {
                let Some(account) = crate::account::rows::row_account_id(member) else {
                    continue;
                };
                if account == self.shared.account_id {
                    continue;
                }
                let id = member.row_uuid();
                self.shared.added_members.borrow_mut().add_found(
                    id,
                    crate::state::AddedMember {
                        space: root.space.clone(),
                        account: account.clone(),
                    },
                    bound,
                );
                listed.push((id, account));
            }
            found.insert(
                *row,
                RootMembers {
                    space: root.space,
                    members: listed,
                },
            );
        }
        Ok(found)
    }

    /// Whether the space root `root_id` was stored by transaction `tx` (a
    /// committed transaction's portable ID): the root's version in the
    /// local history names it.
    async fn stored_in(db: &Db, root_id: &str, tx: &str) -> Result<bool, ClientError> {
        let query = crate::spaces::by_id(
            &format!(
                "{}{}",
                jazz::schema::history::HISTORY_PREFIX,
                crate::account::rows::SPACE_ROOTS
            ),
            root_id,
        )?;
        // From the local store alone, as the space's members are: the wait
        // runs after the write reached the authority, so the root's version
        // is here, and the answer needs no round trip.
        let versions = db
            .all(
                &db.prepare_query(&query)?,
                jazz::db::ReadOpts::for_read_tier(jazz::db::ReadTier::LocalOnly),
            )
            .await?;
        Ok(versions.iter().any(|version| {
            matches!(
                version.cell(jazz::schema::history::TRANSACTION_ID_COLUMN),
                Some(jazz::records::Value::Tuple(parts))
                    if matches!(
                        parts.as_slice(),
                        [jazz::records::Value::U64(time), jazz::records::Value::Uuid(node)]
                            if jazz::model::transaction::TransactionId::from_committed_tx(
                                jazz::tx::TxId::new(
                                    jazz::time::TxTime(*time),
                                    jazz::ids::NodeUuid::from_bytes(*node.as_bytes()),
                                ),
                            )
                            .to_string()
                                == tx
                    )
            )
        }))
    }

    /// The app waits for the key deliveries to the accounts the member rows
    /// `rows` added, whose writes reached the authority: each not
    /// delivered yet gets a targeted pass of its own, due now, so a pass
    /// that ran too early (before the space's root was accepted) need not
    /// wait for its retry. Rows nobody waits for are served by the spaces'
    /// usual passes alone.
    pub fn hurry_member_deliveries(&self, rows: &[RowUuid]) {
        // Offline no pass can run: the wait is answered at once, and the
        // deliveries stay queued for the passes after the reconnect.
        if !self.shared.keys.borrow().online {
            let reason = crate::spaces::offline().describe();
            self.shared
                .added_members
                .borrow_mut()
                .settle_now(rows, crate::state::MemberDelivery::Pending(reason));
            return;
        }
        let spaces = self.shared.added_members.borrow_mut().await_rows(rows);
        for space in spaces {
            self.owe_member_pass(&space);
        }
    }

    /// Tests: how many deliveries each batch of the targeted passes over
    /// added members wrote, taken.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn take_targeted_batches_for_test(&self) -> Vec<usize> {
        std::mem::take(&mut self.shared.member_watch.borrow_mut().targeted_batches)
    }

    /// How many staged member rows are still waited for.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pending_member_changes(&self) -> usize {
        self.shared.member_changes.borrow().len()
    }

    /// Whether this client may write account records over `db` now, under
    /// the stage `db`'s core sent (`publish`'s check). Only for tests of a
    /// stage not heard yet, which no account read reaches on its own.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn may_write_under_stage(&self, db: &jazz::db::Db) -> Result<(), jazz::db::Error> {
        self.observe_stage(db);
        self.check_stage(db)
    }

    /// How many member removals this client wrote whose space's pass has not
    /// run yet. Only for tests of that queue.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pending_member_removals(&self) -> usize {
        self.shared.member_removals.borrow().len()
    }

    /// Content-only test fixtures create accepted roots in memory without
    /// an authority ledger. Record the check made by their fixture setup.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn record_fixture_rotation_check(&self, address: &SpaceAddress) {
        self.shared.note_write(address);
        self.shared
            .keys
            .borrow_mut()
            .rotation_evaluated
            .insert(address.clone());
    }

    /// The table and account pairs covered by live account streams for this
    /// space. Exposed to tests because an unnecessary subscription has no
    /// observable effect on decrypted rows.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn watched_member_accounts(
        &self,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Vec<(&'static str, String)> {
        let space = crate::state::unchecked_address(space);
        let watch = self.shared.member_watch.borrow();
        watch
            .by_account
            .iter()
            .filter(|((table, account), spaces)| {
                spaces.contains(&space)
                    && watch
                        .streams
                        .get(table)
                        .is_some_and(|sub| sub.accounts.contains(account))
            })
            .map(|(key, _)| key.clone())
            .collect()
    }

    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn write_check_reads(&self) -> (usize, usize) {
        let watch = self.shared.member_watch.borrow();
        (watch.last_check_rows, watch.chain_reads)
    }

    /// Delivery rows returned, queries lacking an epoch filter, and total delivery queries since the last call.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn take_delivery_reads(&self) -> (usize, usize, usize) {
        std::mem::take(&mut self.shared.member_watch.borrow_mut().delivery_reads)
    }

    /// Runs the rest of this device's last rotation of `space` now, as the
    /// runtime's background pass would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub async fn finish_rotation_for_test(
        &self,
        db: &jazz::db::Db,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<usize, ClientError> {
        self.finish_rotation(db, &crate::spaces::protocol_address(space)?)
            .await
    }

    /// Leaves the rest of a rotation of `space` pending, with a retry time
    /// already past: what a failed batch leaves when its wait ends while
    /// the client is offline, where nothing serves it.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn stale_rotation_retry_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<(), ClientError> {
        let now = self.shared.now();
        self.shared
            .member_watch
            .borrow_mut()
            .pending_deliveries
            .insert(
                crate::spaces::protocol_address(space)?,
                crate::state::PendingRotation {
                    epoch_id: String::new(),
                    depth: 0,
                    accounts: vec![uuid::Uuid::new_v4().to_string()],
                    failures: 1,
                    version: None,
                    sending: None,
                    retry_at: Some(
                        now.checked_sub(std::time::Duration::from_secs(1))
                            .unwrap_or(now),
                    ),
                },
            );
        Ok(())
    }

    /// Drops the verified account as a pass whose read contradicts it does.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn contradict_account_for_test(&self) {
        self.forget_account_on(jazz_e2ee::protocol::error::ProtocolError::StaleState.into());
    }

    /// The full acquisitions (`"acquire"`), passes (`"pass"`), repair
    /// transactions (`"repair"`, as each attempt begins) and steps of
    /// the session's background pass (`"background"`, before that step's
    /// own work) run since the last call, in order, each with its space.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn take_work_for_test(&self) -> Vec<(&'static str, jazz::e2ee::SpaceAddress)> {
        std::mem::take(&mut self.shared.member_watch.borrow_mut().work)
            .into_iter()
            .map(|(kind, space)| (kind, crate::state::db_address(&space)))
            .collect()
    }

    /// Makes the background pass's step of `space` wait forever (`None`:
    /// none), as one held up by a slow server would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_background_step_of_for_test(&self, space: Option<&jazz::e2ee::SpaceAddress>) {
        self.shared.member_watch.borrow_mut().hold_background_space =
            space.map(crate::state::unchecked_address);
    }

    /// Makes a repair of `table` find rows the authority has not accepted
    /// yet (`None`: no table).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_repair_of_for_test(&self, table: Option<&str>) {
        self.shared.member_watch.borrow_mut().repair_waits = table.map(str::to_owned);
    }

    /// Makes the next repair transaction fail as a failing store would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_next_repair_for_test(&self) {
        self.shared.member_watch.borrow_mut().fail_repair = true;
    }

    /// Queues `rows` rows of `table` in `space` left out for want of
    /// version `epoch_id`, as reads would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn queue_missing_for_test(
        &self,
        table: &str,
        space: &jazz::e2ee::SpaceAddress,
        epoch_id: &str,
        rows: usize,
    ) {
        for _ in 0..rows {
            self.shared.missing(crate::state::Missing {
                table: table.to_owned(),
                id: jazz::ids::RowUuid(uuid::Uuid::new_v4()),
                column: "body".to_owned(),
                space: crate::state::unchecked_address(space),
                epoch_id: epoch_id.to_owned(),
                accepted: true,
            });
        }
    }

    /// Makes the next `count` listings of the background pass's spaces
    /// fail, as a failed read of the local store would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_background_lists_for_test(&self, count: u32) {
        self.shared.member_watch.borrow_mut().fail_background_lists = count;
    }

    /// Makes the steps of the session's background pass wait forever, as
    /// one held up by a slow server would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_background_steps_for_test(&self, hold: bool) {
        self.shared.member_watch.borrow_mut().hold_background = hold;
    }

    /// Saves held-key documents from now on as clients before attestation
    /// at save time stored them: without their verification authenticator,
    /// which the next load adds.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn save_unattested_for_test(&self, unattested: bool) {
        self.shared.member_watch.borrow_mut().saves_unattested = unattested;
    }

    /// Leaves the rest of a rotation of `space` pending, its retry due
    /// `after` from now: what a failed batch leaves.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn rotation_retry_in_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
        after: std::time::Duration,
    ) -> Result<(), ClientError> {
        let now = self.shared.now();
        self.shared
            .member_watch
            .borrow_mut()
            .pending_deliveries
            .insert(
                crate::spaces::protocol_address(space)?,
                crate::state::PendingRotation {
                    epoch_id: String::new(),
                    depth: 0,
                    accounts: vec![uuid::Uuid::new_v4().to_string()],
                    failures: 1,
                    version: None,
                    sending: None,
                    retry_at: Some(now + after),
                },
            );
        Ok(())
    }

    /// Makes the next `count` completions of another device's removal
    /// request refused (`device-not-active`) before they read.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn refuse_removal_completions_for_test(&self, count: u32) {
        self.shared
            .member_watch
            .borrow_mut()
            .refuse_removal_completions
            .0 = count;
    }

    /// How many completions of another device's removal request were
    /// attempted.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn removal_completions_for_test(&self) -> u32 {
        self.shared
            .member_watch
            .borrow()
            .refuse_removal_completions
            .1
    }

    /// Makes the next call completing removal requests fail its account
    /// read, once, after it has `outcomes` outcomes, as a database that
    /// fails between two completions would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_removal_read_after_for_test(&self, outcomes: usize) {
        self.shared
            .member_watch
            .borrow_mut()
            .fail_removal_read_after = Some(outcomes);
    }

    /// The devices whose removal requests completions were attempted for,
    /// in order.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn removal_completion_devices_for_test(&self) -> Vec<String> {
        self.shared
            .member_watch
            .borrow()
            .removal_completion_devices
            .clone()
    }

    /// Lowers the bound of the member-change queue to `bound` (the queue of
    /// member removals has none), so that a test passes it with a few rows.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn bound_member_queue_for_test(&self, bound: usize) {
        self.shared.member_watch.borrow_mut().member_queue_bound = Some(bound);
    }

    /// Makes each rotation's own batch deliver to at most `recipients`
    /// members, leaving the others to its rest, so that a test reaches a
    /// later batch with a few members.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn limit_rotation_first_batch_for_test(&self, recipients: usize) {
        self.shared.member_watch.borrow_mut().rotation_first_batch = Some(recipients);
    }

    /// Makes the next rotation run past its deadline after staging its
    /// rows, before it publishes them, as a slow one would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn expire_next_rotation_for_test(&self) {
        self.shared.member_watch.borrow_mut().expire_next_rotation = true;
    }

    /// Marks `address` as needing rotation, as a pass that read a member's
    /// removal would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn mark_rotation_pending_for_test(&self, address: &SpaceAddress) {
        self.shared.keys.borrow_mut().mark_pending(address);
    }

    /// Makes every delivery pass drop its writes instead of publishing
    /// them, as a server that hides them would make them look.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hide_pass_writes_for_test(&self, hide: bool) {
        self.shared.member_watch.borrow_mut().hide_pass_writes = hide;
    }

    /// Makes every held-chain record fail before it is sealed, as a failed
    /// signature would, while `fail` is set.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_record_seals_for_test(&self, fail: bool) {
        self.shared.member_watch.borrow_mut().fail_record_seals = fail;
    }

    /// Makes the next `count` full acquisitions of a space fail, as a
    /// failed read of the space would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_acquisitions_for_test(&self, count: u32) {
        self.shared.member_watch.borrow_mut().fail_acquisitions = count;
    }

    /// Makes the next `count` batches of a rotation's rest fail once they
    /// have read the space, as a failed write of the batch would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_rotation_batches_for_test(&self, count: u32) {
        self.shared.member_watch.borrow_mut().fail_rotation_batches = count;
    }

    /// Makes the next `count` batches of a rotation's rest find, once they
    /// have read the space, that this device can no longer serve it, as a
    /// device no longer a member or without the current key would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn leave_rotation_batches_for_test(&self, count: u32) {
        self.shared.member_watch.borrow_mut().leave_rotation_batches = count;
    }

    /// Makes the rest of a rotation wait after each batch's transaction
    /// ends, before it applies the batch's outcome to the rest, until
    /// called again with `false`.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_rotation_batches_for_test(&self, hold: bool) {
        self.shared.member_watch.borrow_mut().hold_rotation_batches = hold;
    }

    /// Whether a batch of a rotation's rest is waiting (see
    /// [`E2eeClient::hold_rotation_batches_for_test`]).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn rotation_batch_held_for_test(&self) -> bool {
        self.shared.member_watch.borrow().rotation_batch_held
    }

    /// The rest of this device's last rotation of `space`, if any is
    /// pending: its failed attempts in a row, and how long until its next
    /// attempt may run (`None`: no wait). A rotation with every delivery
    /// sent and only its author's step queued has no rest.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pending_rotation_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<Option<(u32, Option<std::time::Duration>)>, ClientError> {
        let now = self.shared.now();
        let space = crate::spaces::protocol_address(space)?;
        Ok(self
            .shared
            .member_watch
            .borrow()
            .pending_deliveries
            .get(&space)
            .filter(|pending| !pending.accounts.is_empty())
            .map(|pending| {
                (
                    pending.failures,
                    pending.retry_at.map(|at| at.saturating_duration_since(now)),
                )
            }))
    }

    /// The members the rest of this device's last rotation of `space` still
    /// delivers to, in its order (empty: nothing pending).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn rotation_rest_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<Vec<String>, ClientError> {
        let space = crate::spaces::protocol_address(space)?;
        Ok(self
            .shared
            .member_watch
            .borrow()
            .pending_deliveries
            .get(&space)
            .map(|pending| pending.accounts.clone())
            .unwrap_or_default())
    }

    /// The version of this device's last rotation of `space` still queued
    /// (its rest or its author's step): the root record's ID and the
    /// epochs from the root through it.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn queued_rotation_version_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<Option<(String, Vec<String>)>, ClientError> {
        let space = crate::spaces::protocol_address(space)?;
        Ok(self
            .shared
            .member_watch
            .borrow()
            .pending_deliveries
            .get(&space)
            .and_then(|pending| pending.version.clone())
            .map(|version| (version.root, version.epochs)))
    }

    /// Records that an author's step of `space` completed at the version
    /// whose root record is `root` and whose epochs from the root are
    /// `epochs`, as a step that read that chain would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn record_author_step_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
        root: String,
        epochs: Vec<String>,
    ) -> Result<(), ClientError> {
        let space = crate::spaces::protocol_address(space)?;
        self.shared
            .keys
            .borrow_mut()
            .compacted_at
            .insert(space, crate::state::ChainVersion { root, epochs });
        Ok(())
    }

    /// One step of the runtime's background pass over `space`, which this
    /// device holds keys of: its pass, then the rest of its last rotation
    /// of it. Whether the step is done with the space.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub async fn background_step_for_test(
        &self,
        db: &jazz::db::Db,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<bool, ClientError> {
        self.background_step(
            db,
            &crate::spaces::BackgroundSpace {
                space: crate::spaces::protocol_address(space)?,
                held: true,
                newer: false,
            },
        )
        .await
    }

    /// When the runtime is next woken to retry the rest of a rotation:
    /// how long from now (`None`: no retry is scheduled).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn next_rotation_retry_for_test(&self) -> Option<std::time::Duration> {
        let now = self.shared.now();
        self.next_rotation_retry()
            .map(|at| at.saturating_duration_since(now))
    }

    /// Makes the next `count` delivery passes fail before they read, as a
    /// failed read of the space would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_passes_for_test(&self, count: u32) {
        self.shared.member_watch.borrow_mut().fail_passes = count;
    }

    /// Moves the held clock ([`E2eeClient::advance_settle_clock`]) on by
    /// `by` right after the next failed pass over a space whose members
    /// this client changed, or failed attempt at the rest of a rotation,
    /// once: the turn that ran it outlasts the retry's wait.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn outlast_next_retry_wait_for_test(&self, by: std::time::Duration) {
        self.shared.member_watch.borrow_mut().outlast_retry_wait = Some(by);
    }

    /// Makes each delivery pass write at most `batches` batches of at most
    /// `deliveries` deliveries, so that a test reaches the bounds with a
    /// few members.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn limit_passes_for_test(&self, batches: usize, deliveries: usize) {
        self.shared.member_watch.borrow_mut().pass_limits = Some((batches, deliveries));
    }

    /// Makes delivery passes wait after their last read, before they settle
    /// the queue of member changes, until called again with `false`.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_passes_after_read_for_test(&self, hold: bool) {
        self.shared.member_watch.borrow_mut().hold_passes_after_read = hold;
    }

    /// Whether the app waits for any added member row now.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn member_deliveries_waited_for_test(&self) -> bool {
        !self.shared.added_members.borrow().due_spaces().is_empty()
            || self.shared.added_members.borrow().waited_count() > 0
    }

    /// Whether a write of `row` is marked as one that staged its space's
    /// root.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn root_write_marked_for_test(&self, row: RowUuid) -> bool {
        self.shared.added_members.borrow().root_of(row).is_some()
    }

    /// Makes a targeted pass over added members wait once it served its
    /// rows, before it settles them, until called again with `false`.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_targeted_passes_for_test(&self, hold: bool) {
        self.shared.member_watch.borrow_mut().hold_targeted_passes = hold;
    }

    /// Whether a targeted pass is waiting (see
    /// [`E2eeClient::hold_targeted_passes_for_test`]).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn targeted_pass_held_for_test(&self) -> bool {
        self.shared.member_watch.borrow().targeted_held
    }

    /// Makes the author's step of a delivery pass wait once the pass has
    /// decided to run it, before the step's first transaction, until called
    /// again with `false`.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_pass_author_steps_for_test(&self, hold: bool) {
        self.shared.member_watch.borrow_mut().hold_pass_author_steps = hold;
    }

    /// Whether a delivery pass's author's step is waiting (see
    /// [`E2eeClient::hold_pass_author_steps_for_test`]).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pass_author_step_held_for_test(&self) -> bool {
        self.shared.member_watch.borrow().author_step_held
    }

    /// Makes the author's step a sync runs for a rotation with every
    /// delivery sent wait before its first transaction, until called again
    /// with `false`.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_queued_author_steps_for_test(&self, hold: bool) {
        self.shared
            .member_watch
            .borrow_mut()
            .hold_queued_author_steps = hold;
    }

    /// Whether a queued rotation's author's step is waiting (see
    /// [`E2eeClient::hold_queued_author_steps_for_test`]).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn queued_author_step_held_for_test(&self) -> bool {
        self.shared.member_watch.borrow().queued_author_step_held
    }

    /// Whether a delivery pass is waiting after its last read (see
    /// [`E2eeClient::hold_passes_after_read_for_test`]).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pass_held_for_test(&self) -> bool {
        self.shared.member_watch.borrow().pass_held
    }

    /// Makes every commit this client publishes wait for the authority's
    /// acceptance until called again with `false`, as when the acceptance
    /// has not arrived yet.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hold_confirmations_for_test(&self, hold: bool) {
        self.shared.member_watch.borrow_mut().hold_confirmations = hold;
    }

    /// Whether a commit is waiting there now (see
    /// [`E2eeClient::hold_confirmations_for_test`]).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn confirmation_held_for_test(&self) -> bool {
        self.shared.member_watch.borrow().confirmation_held
    }

    /// How many steps wait to be told this client went offline.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn offline_waiters_for_test(&self) -> usize {
        self.shared.offline_waiters.borrow().len()
    }

    /// The pass over `space` this client still owes after changing its
    /// members, if any: its failed or premature passes in a row, and how
    /// long until the next may run (`None`: no wait).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pending_member_pass_for_test(
        &self,
        space: &jazz::e2ee::SpaceAddress,
    ) -> Result<Option<(u32, Option<std::time::Duration>)>, ClientError> {
        let now = self.shared.now();
        let space = crate::spaces::protocol_address(space)?;
        Ok(self
            .shared
            .member_watch
            .borrow()
            .member_passes
            .get(&space)
            .map(|pending| {
                (
                    pending.failures,
                    pending.retry_at.map(|at| at.saturating_duration_since(now)),
                )
            }))
    }

    /// When the runtime is next woken to retry a pass over a space whose
    /// members this client changed: how long from now (`None`: none).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn next_member_pass_retry_for_test(&self) -> Option<std::time::Duration> {
        let now = self.shared.now();
        self.next_member_pass_retry()
            .map(|at| at.saturating_duration_since(now))
    }

    /// Makes the next `count` openings of the key watch fail, as a failed
    /// subscription would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_watch_opens_for_test(&self, count: u32) {
        self.shared.member_watch.borrow_mut().fail_watch_opens = count;
    }

    /// Makes the next [`E2eeClient::sync_spaces`] fail before it serves
    /// anything, as a failed read of the local store would.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn fail_next_sync_for_test(&self) {
        self.shared.member_watch.borrow_mut().fail_next_sync = true;
    }

    /// How this runtime read space chains since the last call.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn take_chain_read_counts(&self) -> crate::state::ChainReadCounts {
        std::mem::take(&mut self.shared.member_watch.borrow_mut().chain_read_counts)
    }

    /// Has reads show none of the device keys of `account` from now on, as if
    /// they had not arrived (`None`: what the server holds).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn hide_device_keys_for_test(&self, account: Option<String>) {
        self.shared.member_watch.borrow_mut().keys_not_shown_of = account;
    }

    /// Rewrites what the server shows of space roots and successors to
    /// this runtime from now on (`None`: what the server holds).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn set_server_view_for_test(&self, view: Option<Rc<crate::state::ServerView>>) {
        self.shared.member_watch.borrow_mut().server_view = view;
    }

    /// Public account histories requested since the last call.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn take_public_account_reads(&self) -> usize {
        std::mem::take(&mut self.shared.member_watch.borrow_mut().public_account_reads)
    }

    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn delivery_mark_checks(&self) -> usize {
        self.shared.member_watch.borrow().delivery_mark_checks
    }

    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn delivery_chain_replays(&self) -> usize {
        self.shared.member_watch.borrow().delivery_chain_replays
    }

    /// Holds the runtime clock still, or moves it on by `by` when
    /// already held (tests: a wait is stepped, never slept).
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn advance_settle_clock(&self, by: std::time::Duration) {
        let now = self.shared.now();
        self.shared.held_clock.set(Some(now + by));
    }

    /// Moves the runtime clock on by `by` and lets it run on from there. A
    /// clock that is held ([`E2eeClient::advance_settle_clock`]) stays.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn pass_settle_time(&self, by: std::time::Duration) {
        self.shared.passed.set(self.shared.passed.get() + by);
    }

    /// The time on the runtime clock, for a test's own deadlines.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn settle_clock(&self) -> web_time::Instant {
        self.shared.now()
    }

    /// This device: its ID and key pairs. [`ClientError::Closed`] once the
    /// store was wiped, here or by another writer: the device's secrets
    /// are dropped then.
    pub fn device(&self) -> Result<std::cell::Ref<'_, LocalDevice>, ClientError> {
        self.shared.device()
    }

    /// The account this runtime is for.
    pub fn account_id(&self) -> &str {
        &self.shared.account_id
    }

    /// Marks this device's approval nonce spent in the private store, and
    /// returns once the store confirmed the save (protocol §2.5, §6.1): the
    /// proof that reveals the nonce is only published after this, so a
    /// device restored from an older copy of its store, whose document
    /// says spent, answers no challenge. Fails if the document already says
    /// spent.
    pub(crate) async fn mark_nonce_spent(&self) -> Result<(), ClientError> {
        let documents = self.documents.lock().await;
        self.ensure_open()?;
        let unrecognised = || ClientError::UnrecognisedDocument(DEVICE_DOCUMENT.to_owned());
        for _ in 0..SAVE_ATTEMPTS {
            let stored = self
                .store
                .load(&self.scope, DEVICE_DOCUMENT)
                .await?
                .ok_or_else(unrecognised)?;
            let mut device = decode_device_document(&stored.bytes)
                .map_err(|_| unrecognised())?
                .ok_or_else(unrecognised)?;
            if matches!(device.approval, StoredApproval::Spent) {
                return Err(ClientError::ApprovalAnswered);
            }
            device.approval = StoredApproval::Spent;
            let bytes = device.encode_document()?;
            match retry_save(
                self.store
                    .save(
                        &self.scope,
                        self.incarnation.get(),
                        DEVICE_DOCUMENT,
                        &bytes,
                        Some(stored.revision),
                    )
                    .await,
            ) {
                Ok(Some(_)) => {
                    self.ensure_open()?;
                    if let Some(device) = self.shared.device.borrow_mut().as_mut() {
                        device.approval_nonce.take();
                    }
                    drop(documents);
                    return Ok(());
                }
                Ok(None) => continue,
                Err(StoreError::Wiped) => return Err(self.close()),
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Calls `listener` with every report from now on, each distinct report
    /// once: `(table, row, column, code)` identifies a report, a
    /// per-space one `(table, space, code)`; a report is withdrawn
    /// ([`Report::Withdrawn`]) when the key arrives (protocol §4.3). The
    /// reports still in the bounded set of ten thousand are delivered first.
    /// Hooks never call out while the database is busy: listeners are
    /// called by the runtime's own operations and [`E2eeClient::flush_reports`].
    pub fn on_report(&self, listener: impl Fn(&Report) + 'static) {
        self.shared.listen(Rc::new(listener));
    }

    /// Delivers the reports reads left since the last call to the
    /// listeners. The runtime's reads and writes do it themselves; a host
    /// that reads the database directly calls it afterwards.
    pub fn flush_reports(&self) {
        self.shared.flush(Vec::new());
    }

    /// Test observation: takes every report reads made since the last
    /// call, oldest first, whether or not it was delivered and before
    /// listeners' de-duplication, so a test can tell which read made one.
    /// Listeners still get them as usual.
    #[cfg(any(test, feature = "testing"))]
    pub fn take_reports(&self) -> Vec<Report> {
        self.shared.taken.borrow_mut().drain(..).collect()
    }

    /// Calls `f` with the keys this device holds.
    #[cfg(any(test, feature = "testing"))]
    pub fn with_held<T>(&self, f: impl FnOnce(&jazz_e2ee::protocol::content::HeldKeys) -> T) -> T {
        f(&self.shared.keys.borrow().held)
    }

    /// Test observation: refused space-root creations this client remembers.
    #[cfg(any(test, feature = "testing"))]
    pub fn refused_creations(&self) -> usize {
        self.shared.creations.borrow().refused.len()
    }

    /// Test setup: remember a refused space-root creation, as the refusal hook
    /// does when the host collects it.
    #[cfg(any(test, feature = "testing"))]
    pub fn note_refused_creation(&self, root_id: &str, error: jazz::db::Error) {
        self.shared
            .creations
            .borrow_mut()
            .refused
            .insert(root_id.to_owned(), error);
    }

    /// How many account sealing key pairs the verified account's epoch
    /// keys keep (`None`: no verified account, and nothing kept). Only for
    /// tests of when they are let go.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub fn kept_account_key_pairs(&self) -> Option<usize> {
        self.account
            .borrow()
            .as_ref()
            .map(|account| account.epoch_keys.derived_sealing_key_pairs())
    }

    /// Test observation for a host retaining its client through shutdown.
    #[cfg(any(test, feature = "testing"))]
    pub fn has_device_account_identity(&self) -> bool {
        self.device_account.borrow().is_some()
    }

    /// Closes the client and drops the device, account and held space keys.
    pub(crate) fn close(&self) -> ClientError {
        self.shared.forget_secrets();
        self.device_account.borrow_mut().take();
        self.account.borrow_mut().take();
        self.verified_read.borrow_mut().take();
        self.awaiting_read.borrow_mut().take();
        // Refused creations belong to this run's device and account.
        self.shared.creations.borrow_mut().refused.clear();
        ClientError::Closed
    }

    /// Refuses new writes, waits for the current store operation to settle,
    /// and clears secrets while the host can still answer store requests.
    pub(crate) async fn shutdown(&self) {
        self.shared.keys.borrow_mut().closed = true;
        let mut documents = self.documents.lock().await;
        self.close();
        *documents = Documents::default();
    }

    /// Keep the merge annotations received since the last call in the
    /// private store (protocol §5.7, §6.1), protected at rest like the
    /// device's secrets, so a restart, offline too, still knows which
    /// cells are pending. At most [`crate::merges::KEPT_ANNOTATIONS`], the
    /// newest. Nothing to keep: nothing is written.
    ///
    /// Cancel-safe: the annotations stay unsaved until their save is done,
    /// so a call dropped part-way (a waiting read cut at its deadline)
    /// loses nothing, and the next call saves them.
    ///
    /// Saves are serialized, each taking its snapshot under the documents
    /// lock: a later save always holds what an earlier one did, so an older
    /// annotation never overwrites a newer one (`Pending` over `Resolved`).
    pub async fn keep_merge_annotations(&self) -> Result<(), ClientError> {
        let _documents = self.documents.lock().await;
        let (new, through) = self.shared.merges.borrow().to_save();
        if new.is_empty() {
            return Ok(());
        }
        self.save_annotations(&new).await?;
        self.shared.merges.borrow_mut().saved(through);
        Ok(())
    }

    /// Under the documents lock ([`Self::keep_merge_annotations`]).
    async fn save_annotations(&self, new: &[jazz::db::MergeAnnotation]) -> Result<(), ClientError> {
        use crate::merges::{
            ANNOTATIONS_DOCUMENT, decode_annotations, encode_annotations, merge_annotations,
        };
        for _ in 0..SAVE_ATTEMPTS {
            self.ensure_open()?;
            let stored = self.store.load(&self.scope, ANNOTATIONS_DOCUMENT).await?;
            let kept = match &stored {
                Some(stored) => {
                    let bytes = self.store.unprotect(&stored.bytes).await?;
                    decode_annotations(&bytes).unwrap_or_else(|| {
                        self.skipped(ANNOTATIONS_DOCUMENT, "not a merge-annotations document");
                        Vec::new()
                    })
                }
                None => Vec::new(),
            };
            let all = merge_annotations(kept, new.iter().cloned());
            let bytes = self.store.protect(&encode_annotations(&all)).await?;
            match self
                .store
                .save(
                    &self.scope,
                    self.incarnation.get(),
                    ANNOTATIONS_DOCUMENT,
                    &bytes,
                    stored.as_ref().map(|stored| stored.revision),
                )
                .await
            {
                Ok(_) => return Ok(()),
                Err(StoreError::Conflict) => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Give `db` back the merge annotations kept in the private store
    /// ([`Self::keep_merge_annotations`]), read when the runtime opened:
    /// no store call of its own.
    pub async fn restore_merge_annotations(&self, db: &Db) -> Result<(), ClientError> {
        self.ensure_open()?;
        let restored = std::mem::take(&mut self.shared.merges.borrow_mut().restored);
        if !restored.is_empty() {
            db.restore_merge_annotations(&restored);
        }
        Ok(())
    }

    /// `value` sealed as `table`'s row `row`, column `column` in space
    /// row `space` would be written now (H2): a cell record a resolution
    /// can carry (E2EE §5.7). Tests use it to store resolutions until the
    /// runtime resolves (plan step 8).
    #[cfg(any(test, feature = "testing"))]
    pub fn seal_cell_for_test(
        &self,
        table: &str,
        row: jazz::ids::RowUuid,
        column: &str,
        space: &jazz::records::Value,
        value: jazz::records::Value,
    ) -> Vec<u8> {
        let mut cells = BTreeMap::from([(column.to_owned(), value)]);
        let mut insert_only = BTreeMap::new();
        let mut companions = Vec::new();
        let mut write = jazz::e2ee::WriteCells {
            table,
            row,
            kind: jazz::e2ee::WriteKind::Update,
            cells: &mut cells,
            insert_only: &mut insert_only,
            streamed_column: None,
            stream_root: None,
            stored_space: Some(space),
            companion_rows: &mut companions,
        };
        self.hooks.seal_write(&mut write).expect("sealed");
        match cells.remove(column) {
            Some(jazz::records::Value::Bytes(bytes)) => bytes,
            other => panic!("not sealed: {other:?}"),
        }
    }

    /// The merge budget derivations use (`MERGE_WORK_BUDGET` by default):
    /// a test sets Core's and the client's alike.
    pub fn set_merge_budget(&self, budget: u64) {
        self.shared.merges.borrow_mut().budget = budget;
    }

    /// Check every stored resolution against the derivation from its
    /// mark's inputs, reporting `merge-mismatch` where they differ
    /// (protocol §5.7). Off by default in apps; on in tests.
    pub fn set_merge_mismatch_check(&self, on: bool) {
        self.shared.merges.borrow_mut().check = on;
    }

    pub(crate) fn ensure_open(&self) -> Result<(), ClientError> {
        if self.shared.keys.borrow().closed {
            Err(ClientError::Closed)
        } else {
            Ok(())
        }
    }

    /// Holds `space`'s keys (from an acquisition, or this device's own
    /// creation) once they are stored: they are kept with what is already
    /// held under the same root (§6.2), and only that root's document is
    /// rewritten. The keys become usable only after the store confirms the
    /// save, so a key the device could lose on a restart never seals a
    /// write; a failed save holds nothing. A save that meets another
    /// writer's reads its document again and merges, this device's keys
    /// winning except over a `refused` mark. A keep that changes nothing
    /// the document stores writes nothing; its caller checks for another
    /// runtime's wipe instead ([`Self::ensure_not_wiped`]).
    pub async fn keep(&self, space: HeldSpace) -> Result<(), ClientError> {
        let mut documents = self.documents.lock().await;
        self.ensure_open()?;
        let root_id = space.root_id().to_owned();
        let name = format!("{HELD_PREFIX}{root_id}");
        if documents.unrecognised.contains(&name) {
            return Err(ClientError::UnrecognisedDocument(name));
        }
        let mut staged = {
            let keys = self.shared.keys.borrow();
            let base = keys.held.space(&root_id).cloned().or_else(|| {
                documents
                    .held
                    .get(&root_id)
                    .and_then(|state| state.lineage.clone())
            });
            match base {
                Some(mut base) => {
                    base.keep(space)?;
                    base
                }
                None => space,
            }
        };
        self.attest(&documents, &mut staged);
        let unchanged = |staged: &HeldSpace| {
            self.shared
                .keys
                .borrow()
                .held
                .space(&root_id)
                .is_some_and(|held| held.same_stored_state(staged))
        };
        if unchanged(&staged)
            && documents
                .held
                .get(&root_id)
                .is_some_and(|state| state.confirmed)
        {
            return Ok(());
        }
        // One more attempt for a save found authenticated after another
        // runtime cleared verification: that is noticed once a session.
        let mut attempts = SAVE_ATTEMPTS;
        let mut attempt = 0;
        while attempt < attempts {
            attempt += 1;
            // A wipe that began while a save was in flight wins: nothing
            // more is written or held.
            self.ensure_open()?;
            self.attest(&documents, &mut staged);
            let state = documents.held.entry(root_id.clone()).or_default();
            let (bytes, sealed) = {
                let device = self.shared.device()?;
                Self::owner_of(&self.shared, &device).seal_stored_document_reusing(
                    &staged,
                    &state.carried,
                    state.removals,
                    &state.sealed,
                    &mut **self.shared.random.borrow_mut(),
                )?
            };
            match retry_save(
                self.store
                    .save(
                        &self.scope,
                        self.incarnation.get(),
                        &name,
                        &bytes,
                        state.revision,
                    )
                    .await,
            ) {
                Ok(Some(revision)) => {
                    state.revision = Some(revision);
                    state.lineage = None;
                    state.sealed = sealed;
                    // An authenticated save is checked once it is stored:
                    // if another runtime cleared verification since this
                    // one opened (its marker changed), before this save or
                    // while it was stored, perhaps before this document
                    // existed to be cleared, the document is saved again
                    // unattested.
                    if staged.is_checked()
                        && self.notice_cleared_verification(&mut documents).await?
                    {
                        attempts += 1;
                        continue;
                    }
                    let state = documents.held.get_mut(&root_id).expect("saved");
                    self.ensure_open()?;
                    {
                        let mut keys = self.shared.keys.borrow_mut();
                        keys.held.hold(staged.clone())?;
                        // What it holds is what was stored, checked depth
                        // included.
                        keys.held.set_checked_as(&staged);
                    }
                    state.confirmed = unchanged(&staged);
                    return Ok(());
                }
                Ok(None) => {
                    // Another writer saved this root's document: take its
                    // keys too, then write both.
                    documents.held.remove(&root_id);
                    let theirs = match self.store.load(&self.scope, &name).await? {
                        Some(stored) => {
                            self.read_held(&mut documents, &name, &root_id, stored, false)
                                .await?
                        }
                        None => None,
                    };
                    if documents.unrecognised.contains(&name) {
                        return Err(ClientError::UnrecognisedDocument(name));
                    }
                    if let Some(state) = documents.held.get_mut(&root_id) {
                        state.lineage = None;
                    }
                    if let Some(mut theirs) = theirs {
                        theirs.keep(staged)?;
                        staged = theirs;
                    }
                }
                Err(StoreError::Wiped) => return Err(self.close()),
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Marks `staged` checked through its published run before it is sealed
    /// (every key a held space holds passed its checks on this device), so
    /// its document is stored authenticated and the next load checks no
    /// record again and writes nothing back; unless verification was
    /// cleared this session.
    fn attest(&self, documents: &Documents, staged: &mut HeldSpace) {
        let unattested = documents.unattested;
        #[cfg(any(test, feature = "testing"))]
        let unattested = unattested || self.shared.member_watch.borrow().saves_unattested;
        if unattested {
            staged.clear_checked();
        } else {
            staged.mark_checked();
        }
    }

    /// After a save that authenticated a held-key document: whether another
    /// runtime of this device cleared the stored verification since this
    /// one opened (its marker changed). Then this runtime stops
    /// authenticating too, for the rest of the session, and forgets the
    /// depths it checked, so it writes no authenticator back to a document
    /// that runtime cleared. One read of the small marker document per
    /// authenticated save; a read that fails counts as a clear. Returns
    /// whether it noticed the clear now. A save of the document again
    /// that fails then leaves its root unconfirmed and its keys not held,
    /// so the next keep of it in the session saves it unattested.
    async fn notice_cleared_verification(
        &self,
        documents: &mut Documents,
    ) -> Result<bool, ClientError> {
        if documents.unattested {
            return Ok(false);
        }
        // A marker that cannot be read counts as changed: the document just
        // saved is saved again unattested rather than left trusted.
        let changed = match self.store.load(&self.scope, VERIFICATION_DOCUMENT).await {
            Ok(stored) => stored.map(|stored| stored.bytes) != documents.verification,
            Err(_) => true,
        };
        self.ensure_open()?;
        if changed {
            documents.unattested = true;
            self.shared.keys.borrow_mut().held.clear_verified_history();
            for state in documents.held.values_mut() {
                state.confirmed = false;
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Fails closed, as a save into a wiped store does, when the store no
    /// longer holds this runtime's device: another runtime wiped it, and
    /// perhaps opened a new device since. One read of the small device
    /// document. A device document this runtime cannot read (a newer
    /// runtime's format) is this device's only while the scope is still
    /// the incarnation this runtime opened: a wipe and a new enrolment
    /// by a newer runtime make a new one. That costs a second store call,
    /// `open_scope` (a host's `openScope`), each time such a document is
    /// read. The two calls are not atomic: a wipe between them makes
    /// `open_scope` create an empty scope with a new incarnation, which
    /// holds no keys and differs from this runtime's, so the runtime
    /// closes.
    pub(crate) async fn ensure_not_wiped(&self) -> Result<(), ClientError> {
        let stored = self.store.load(&self.scope, DEVICE_DOCUMENT).await?;
        self.ensure_open()?;
        let ours = match stored.map(|stored| decode_device_document(&stored.bytes)) {
            None | Some(Ok(None)) => false,
            Some(Ok(Some(device))) => device.id == self.shared.device()?.id,
            Some(Err(_)) => {
                let incarnation = self.store.open_scope(&self.scope).await?;
                self.ensure_open()?;
                incarnation == self.incarnation.get()
            }
        };
        if ours { Ok(()) } else { Err(self.close()) }
    }

    /// Removes verification hints before publishing an account reset or
    /// recovering an account with the same local device.
    pub(crate) async fn clear_verified_history(&self) -> Result<(), ClientError> {
        let mut documents = self.documents.lock().await;
        self.ensure_open()?;
        documents.unattested = true;
        self.write_verification_marker(&mut documents).await?;
        self.shared.keys.borrow_mut().held.clear_verified_history();
        for state in documents.held.values_mut() {
            state.confirmed = false;
        }
        for name in self.store.list(&self.scope).await? {
            let Some(root) = name.strip_prefix(HELD_PREFIX) else {
                continue;
            };
            let mut cleared = false;
            for _ in 0..SAVE_ATTEMPTS {
                self.ensure_open()?;
                let Some(stored) = self.store.load(&self.scope, &name).await? else {
                    cleared = true;
                    break;
                };
                let Some(bytes) = StoreOwner::clear_document_verification(&stored.bytes) else {
                    cleared = true;
                    break;
                };
                let saved = self
                    .store
                    .save(
                        &self.scope,
                        self.incarnation.get(),
                        &name,
                        &bytes,
                        Some(stored.revision),
                    )
                    .await;
                match retry_save(saved) {
                    Ok(Some(revision)) => {
                        if let Some(state) = documents.held.get_mut(root)
                            && state.revision == Some(stored.revision)
                        {
                            state.revision = Some(revision);
                        }
                        cleared = true;
                        break;
                    }
                    Ok(None) => {}
                    Err(StoreError::Wiped) => return Err(self.close()),
                    Err(error) => return Err(error.into()),
                }
            }
            if !cleared {
                return Err(StoreError::Conflict.into());
            }
        }
        // Again once they are cleared: a runtime that read the marker at
        // open while they were being cleared finds it changed.
        self.write_verification_marker(&mut documents).await?;
        Ok(())
    }

    /// Writes a new random verification marker ([`VERIFICATION_DOCUMENT`]),
    /// before the stored verification is cleared, so that another runtime
    /// of this device that saves after it was cleared finds it changed,
    /// and again after.
    async fn write_verification_marker(
        &self,
        documents: &mut Documents,
    ) -> Result<(), ClientError> {
        let mut marker = vec![0u8; 16];
        self.shared
            .random
            .borrow_mut()
            .fill(&mut marker)
            .map_err(|_| StoreError::Failed("no random marker".into()))?;
        for _ in 0..SAVE_ATTEMPTS {
            self.ensure_open()?;
            let current = self.store.load(&self.scope, VERIFICATION_DOCUMENT).await?;
            let saved = self
                .store
                .save(
                    &self.scope,
                    self.incarnation.get(),
                    VERIFICATION_DOCUMENT,
                    &marker,
                    current.map(|stored| stored.revision),
                )
                .await;
            match retry_save(saved) {
                Ok(Some(_)) => {
                    documents.verification = Some(marker);
                    break;
                }
                // Another runtime changed it meanwhile: it changed either way.
                Ok(None) => {}
                Err(StoreError::Wiped) => return Err(self.close()),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Whether the store holds a floor record of `account_id`, whether or
    /// not it was read: one that was damaged, failed its checks or is of a
    /// format this runtime does not read was still written by a
    /// verification, which [`Self::floor`] leaves out.
    pub async fn has_floor_record(&self, account_id: &str) -> bool {
        self.documents.lock().await.floors.contains_key(account_id)
    }

    /// The newest state of `account_id` this device verified, if any
    /// (§2.4, "Floors").
    pub async fn floor(&self, account_id: &str) -> Option<AccountFloor> {
        let documents = self.documents.lock().await;
        documents
            .floors
            .get(account_id)
            .and_then(|(floor, _)| floor.clone())
    }

    /// Stores `floor` as `account_id`'s floor, signed by the device. A floor
    /// only moves forward: one of an earlier cut, a lower generation or an
    /// earlier epoch position than the stored floor is `stale-state`, and
    /// nothing is written. `state` is the state `floor` is of: it is checked
    /// against the stored floor here too (`AccountState::check_floor`), as
    /// another tab may have stored one since the caller checked.
    pub(crate) async fn advance_floor_to(
        &self,
        account_id: &str,
        floor: &AccountFloor,
        state: &AccountState,
    ) -> Result<(), ClientError> {
        self.store_floor(account_id, floor, Some(state)).await
    }

    /// [`Self::advance_floor_to`] without the state, for a test's made-up
    /// floors: only the order of the floors is checked.
    #[doc(hidden)]
    #[cfg(any(test, feature = "testing"))]
    pub async fn advance_floor(
        &self,
        account_id: &str,
        floor: &AccountFloor,
    ) -> Result<(), ClientError> {
        self.store_floor(account_id, floor, None).await
    }

    async fn store_floor(
        &self,
        account_id: &str,
        floor: &AccountFloor,
        state: Option<&AccountState>,
    ) -> Result<(), ClientError> {
        let mut documents = self.documents.lock().await;
        self.ensure_open()?;
        let name = format!("{FLOOR_PREFIX}{account_id}");
        for _ in 0..SAVE_ATTEMPTS {
            if documents.unrecognised.contains(&name) {
                return Err(ClientError::UnrecognisedDocument(name));
            }
            let (current, revision) = match documents.floors.get(account_id) {
                Some((current, revision)) => (current.as_ref(), Some(*revision)),
                None => (None, None),
            };
            if let (Some(state), Some(current)) = (state, current) {
                state.check_floor(floor.through, current)?;
            }
            // Every field that orders states moves forward: the cut, the
            // generation and the current epoch's position (§6.3a). A later
            // generation's epochs follow the earlier one's on the ledger.
            if current.is_some_and(|current| {
                floor.through < current.through
                    || floor.generation < current.generation
                    || floor.epoch_position < current.epoch_position
            }) {
                return Err(ProtocolError::StaleState.into());
            }
            let bytes = {
                let device = self.shared.device()?;
                Self::owner_of(&self.shared, &device)
                    .seal_floor(account_id, floor)?
                    .encode()?
            };
            match retry_save(
                self.store
                    .save(&self.scope, self.incarnation.get(), &name, &bytes, revision)
                    .await,
            ) {
                Ok(Some(revision)) => {
                    self.ensure_open()?;
                    documents
                        .floors
                        .insert(account_id.to_owned(), (Some(floor.clone()), revision));
                    return Ok(());
                }
                Ok(None) => {
                    documents.floors.remove(account_id);
                    if let Some(stored) = self.store.load(&self.scope, &name).await? {
                        self.load_floor(&mut documents, &name, account_id, stored, &mut None)?;
                    }
                }
                Err(StoreError::Wiped) => return Err(self.close()),
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Conflict.into())
    }

    /// Wipes this account's private state (held keys, floors, the device)
    /// and enrolls a new local device in a new incarnation of the scope,
    /// keeping the runtime open (§2.4, "Floors"): what a device the account
    /// no longer has does before it requests approval again. If the old
    /// incarnation cannot be deleted or the new device cannot be stored, the
    /// runtime is closed and the error returned.
    pub(crate) async fn reenrol(&self) -> Result<(), ClientError> {
        let mut documents = self.documents.lock().await;
        self.ensure_open()?;
        {
            // Everything but what describes the open database starts again.
            let mut keys = self.shared.keys.borrow_mut();
            *keys = KeyState {
                catalogue: keys.catalogue.take(),
                online: keys.online,
                closed: keys.closed,
                ..Default::default()
            };
        }
        *self.shared.creations.borrow_mut() = Default::default();
        *self.shared.member_watch.borrow_mut() = Default::default();
        self.shared.written.borrow_mut().clear();
        // What belongs to the device and account that are gone: versions its
        // reads found missing.
        self.shared.missing.borrow_mut().clear();
        // Its reports, and the spaces watched for them.
        self.shared.reset_reports();
        self.reconciled.borrow_mut().clear();
        *self.account.borrow_mut() = None;
        *self.verified_read.borrow_mut() = None;
        *self.awaiting_read.borrow_mut() = None;
        *self.shared.account_dropped.borrow_mut() = None;
        *documents = Documents::default();
        // Once the old incarnation is deleted, the runtime has no device
        // until the new one is stored: any failure from here closes it, so
        // nothing runs on as a device the store no longer has.
        let renewed = async {
            self.store.delete(&self.scope).await?;
            let incarnation = self.store.open_scope(&self.scope).await?;
            let device = Self::load_device(
                DeviceLoad {
                    store: &*self.store,
                    incarnation,
                    registry: &self.shared.registry,
                    selected: &self.shared.selected,
                    domain: &self.shared.domain,
                    account_id: &self.shared.account_id,
                    scope: &self.scope,
                },
                None,
                &mut SharedRandom(&self.shared.random),
            )
            .await?;
            Ok::<_, ClientError>((incarnation, device))
        };
        let (incarnation, device) = match renewed.await {
            Ok(renewed) => renewed,
            Err(error) => {
                self.close();
                return Err(error);
            }
        };
        self.ensure_open()?;
        self.incarnation.set(incarnation);
        *self.shared.device.borrow_mut() = Some(device);
        Ok(())
    }

    /// Wipes this account's private state from the store: the device, every
    /// held key and every floor (§6.4). The runtime is closed first, so no
    /// write still in flight or made later recreates the store; it waits
    /// for writes in flight, then deletes. Closing drops the device's
    /// secrets, its approval nonce and the held keys from memory (each
    /// zeroed on drop), and [`E2eeClient::device`] fails from then on. A
    /// failed deletion is returned: the wipe is unfinished, and the runtime
    /// stays closed.
    pub async fn wipe(&self) -> Result<(), ClientError> {
        self.close();
        let mut documents = self.documents.lock().await;
        *documents = Documents::default();
        self.store.delete(&self.scope).await?;
        Ok(())
    }
}

/// Settles once `client` is told it is offline, at once if it is (see
/// [`E2eeClient::while_online`]). It keeps its waker among the client's
/// offline waiters while it waits, and takes it out when it ends.
struct UntilOffline<'a> {
    client: &'a E2eeClient,
    id: Option<u64>,
}

impl std::future::Future for UntilOffline<'_> {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let shared = &self.client.shared;
        if !shared.keys.borrow().online {
            return std::task::Poll::Ready(());
        }
        let id = match self.id {
            Some(id) => id,
            None => {
                let id = shared.next_offline_waiter.get();
                shared.next_offline_waiter.set(id.wrapping_add(1));
                self.id = Some(id);
                id
            }
        };
        let mut waiters = shared.offline_waiters.borrow_mut();
        match waiters.iter_mut().find(|(entry, _)| *entry == id) {
            Some((_, waker)) => waker.clone_from(context.waker()),
            None => waiters.push((id, context.waker().clone())),
        }
        std::task::Poll::Pending
    }
}

impl Drop for UntilOffline<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.client
                .shared
                .offline_waiters
                .borrow_mut()
                .retain(|(entry, _)| *entry != id);
        }
    }
}
