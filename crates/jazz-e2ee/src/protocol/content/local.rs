//! The device document and the floor records of the private store
//! (`E2EE_PROTOCOL.md` §6.1, §6.3a), beside the held-key documents of
//! [`super::store`].
//!
//! ```text
//! device document: { format: "jazz-e2ee-local-devices-v3",
//!                    devices: [ { scope, id, mechanism, version, publicKey,
//!                                 privateKey, signingMechanism,
//!                                 signingVersion, signingPublicKey,
//!                                 signingPrivateKey, approval } … ] }
//! approval:        { format: "jazz-e2ee-approval-nonce-v1", commitment,
//!                    nonce } or { format, commitment, spent: true }
//! floor record:    { format: "jazz-e2ee-floor-v1", binding, account,
//!                    through: "<decimal>", generation: "<decimal>", rootId,
//!                    rootKeys, epochId, epochPosition: "<decimal>",
//!                    activeDevice?, signature }
//! held chain:      { format: "jazz-e2ee-held-chain-v1", binding, rootId,
//!                    depth: "<decimal>", prefix, positions: ["<decimal>" …],
//!                    mechanisms: [ { id, version } … ],
//!                    stage: { current, earlier: [ { stage, until } … ] },
//!                    signature }
//! stage:           { name: "accept" } | { name: "unpublished-only", from }
//!                  | { name: "refuse", unpublishedFrom, from }, cuts as
//!                    "<decimal>"
//! ```
//!
//! Every value is canonical JSON, bytes as arrays; a decoder rebuilds the
//! record and refuses input whose canonical encoding differs. The device's
//! private keys and its approval nonce are stored only as the platform's
//! protected blobs (§6.1): this module never sees them in the clear, and the
//! runtime protects and unprotects them. The approval nonce answers at most
//! one challenge (§2.2): once the device reveals it, the document says
//! `spent` and holds no nonce, so a later load cannot answer again.
//!
//! A floor record is signed by the device over `B(format, record without
//! signature)`, like a lineage record, and is accepted on load only if its
//! binding is this device's, it names the expected account and its
//! signature verifies.
//!
//! A held-chain record says how far this device verified a space's chain
//! (§6.2): the root and the first `depth` successors of the held lineage,
//! whose lineage prefix hash is `prefix`, accepted at `positions` (root
//! first), by a reader routing the signing `mechanisms`. It is signed like
//! a floor record.

use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::agility::{KeyPair, MechanismId, PublicKey, SecretKey};
use crate::protocol::post_quantum::{ClassicalKeys, EarlierStage, StageHistory};
use crate::protocol::records::space::{SpaceRoot, SpaceSuccessor};
use crate::protocol::space::VerifiedPrefix;
use crate::registry::Registry;

use super::super::account::AccountFloor;
use super::super::account::build::{ApprovalNonce, LocalDevice};
use super::super::canonical::{self, Value, invalid, parse_canonical};
use super::super::domain::AppDomain;
use super::super::error::{ProtocolError, ProtocolResult};
use super::super::position::{Accepted, Position};
use super::super::records::KeyColumns;
use super::super::records::account::nonce_commitment;
use super::store::{Rejection, StoreOwner, verify_stored_signature};
use super::stored::{
    Binding, Fields, UnrecognisedDocument, ensure_canonical, prefix_hash, stored_row,
};

/// The format of the device document.
pub const DEVICE_DOCUMENT_FORMAT: &str = "jazz-e2ee-local-devices-v3";
/// The format of a device's approval nonce state.
pub const APPROVAL_NONCE_FORMAT: &str = "jazz-e2ee-approval-nonce-v1";
/// The format of a floor record.
pub const FLOOR_FORMAT: &str = "jazz-e2ee-floor-v1";
/// The format of a held-chain record.
pub const HELD_CHAIN_FORMAT: &str = "jazz-e2ee-held-chain-v1";

fn decimal(value: u64) -> Value {
    Value::String(value.to_string())
}

/// A decimal string without sign or leading zero.
fn parse_decimal(value: &Value) -> ProtocolResult<u64> {
    let text = value.as_str()?;
    if matches!(text.as_bytes(), [b'+', ..] | [b'0', _, ..]) {
        return invalid("not a canonical decimal");
    }
    text.parse::<u64>()
        .map_err(|_| ProtocolError::InvalidRecord("not a canonical decimal"))
}

/// The approval nonce of a stored device (§2.2): protected at rest until
/// the device answers a challenge with it, then only marked spent.
#[derive(Clone, PartialEq, Eq)]
pub enum StoredApproval {
    /// The nonce as the platform's protected blob.
    Unspent { protected_nonce: Vec<u8> },
    /// The device answered a challenge: it answers no other.
    Spent,
}

impl core::fmt::Debug for StoredApproval {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::Unspent { .. } => "Unspent(..)",
            Self::Spent => "Spent",
        })
    }
}

/// The one device of a device document, its secrets protected (§6.1).
#[derive(Clone, PartialEq, Eq)]
pub struct StoredDevice {
    /// The document's scope, `Dₐ(account)`.
    pub scope: String,
    pub id: String,
    pub sealing: PublicKey,
    pub protected_sealing_key: Vec<u8>,
    pub signing: PublicKey,
    pub protected_signing_key: Vec<u8>,
    /// The commitment to the approval nonce, which the request carries.
    pub approval_commitment: [u8; 32],
    pub approval: StoredApproval,
}

impl core::fmt::Debug for StoredDevice {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StoredDevice")
            .field("scope", &self.scope)
            .field("id", &self.id)
            .field("approval", &self.approval)
            .finish_non_exhaustive()
    }
}

/// The secrets of a stored device, unprotected by the runtime.
pub struct DeviceSecrets {
    pub sealing: SecretKey,
    pub signing: SecretKey,
    /// The approval nonce, `None` once spent.
    pub approval_nonce: Option<Zeroizing<Vec<u8>>>,
}

impl StoredDevice {
    fn value(&self) -> Value {
        let mut approval = vec![
            ("format", Some(Value::string(APPROVAL_NONCE_FORMAT))),
            ("commitment", Some(Value::bytes(&self.approval_commitment))),
        ];
        match &self.approval {
            StoredApproval::Unspent { protected_nonce } => {
                approval.push(("nonce", Some(Value::bytes(protected_nonce))));
            }
            StoredApproval::Spent => approval.push(("spent", Some(Value::Bool(true)))),
        }
        Value::object(vec![
            ("scope", Some(Value::string(&self.scope))),
            ("id", Some(Value::string(&self.id))),
            ("mechanism", Some(Value::string(&self.sealing.mechanism.id))),
            (
                "version",
                Some(Value::Number(self.sealing.mechanism.version.into())),
            ),
            ("publicKey", Some(Value::bytes(&self.sealing.bytes))),
            (
                "privateKey",
                Some(Value::bytes(&self.protected_sealing_key)),
            ),
            (
                "signingMechanism",
                Some(Value::string(&self.signing.mechanism.id)),
            ),
            (
                "signingVersion",
                Some(Value::Number(self.signing.mechanism.version.into())),
            ),
            ("signingPublicKey", Some(Value::bytes(&self.signing.bytes))),
            (
                "signingPrivateKey",
                Some(Value::bytes(&self.protected_signing_key)),
            ),
            ("approval", Some(Value::object(approval))),
        ])
    }

    fn from_value(value: &Value) -> ProtocolResult<Self> {
        let fields = Fields::new(value)?;
        let approval = Fields::new(fields.get("approval")?)?;
        approval.format(APPROVAL_NONCE_FORMAT)?;
        let commitment: [u8; 32] = approval
            .bytes("commitment")?
            .try_into()
            .map_err(|_| ProtocolError::InvalidRecord("commitment length"))?;
        let nonce = fields.get("approval")?.field("nonce");
        let spent = fields.get("approval")?.field("spent");
        let state = match (nonce, spent) {
            (Some(nonce), None) => StoredApproval::Unspent {
                protected_nonce: nonce.as_bytes()?,
            },
            (None, Some(Value::Bool(true))) => StoredApproval::Spent,
            _ => return invalid("the approval nonce is either present or spent"),
        };
        let device = Self {
            scope: fields.string("scope")?,
            id: fields.string("id")?,
            sealing: PublicKey {
                mechanism: MechanismId::new(
                    fields.string("mechanism")?,
                    fields.version("version", "version range")?,
                ),
                bytes: fields.bytes("publicKey")?,
            },
            protected_sealing_key: fields.bytes("privateKey")?,
            signing: PublicKey {
                mechanism: MechanismId::new(
                    fields.string("signingMechanism")?,
                    fields.version("signingVersion", "version range")?,
                ),
                bytes: fields.bytes("signingPublicKey")?,
            },
            protected_signing_key: fields.bytes("signingPrivateKey")?,
            approval_commitment: commitment,
            approval: state,
        };
        ensure_canonical(value, &device.value())?;
        Ok(device)
    }

    /// The device document holding this device, the only one of its scope.
    pub fn encode_document(&self) -> ProtocolResult<Vec<u8>> {
        Value::object(vec![
            ("format", Some(Value::string(DEVICE_DOCUMENT_FORMAT))),
            ("devices", Some(Value::Array(vec![self.value()]))),
        ])
        .encode()
    }

    /// The device, with its secrets as the runtime unprotected them. The
    /// approval nonce must open the stored commitment.
    pub fn into_local(self, secrets: DeviceSecrets) -> ProtocolResult<LocalDevice> {
        let approval_nonce = match (&self.approval, secrets.approval_nonce) {
            (StoredApproval::Spent, None) => None,
            (StoredApproval::Unspent { .. }, Some(nonce)) => {
                let nonce: [u8; 32] = nonce
                    .as_slice()
                    .try_into()
                    .map_err(|_| ProtocolError::InvalidRecord("approval nonce length"))?;
                let nonce = Zeroizing::new(nonce);
                // Constant time: the nonce is secret until it is revealed.
                let commitment = nonce_commitment(&self.id, &nonce[..])?;
                if !bool::from(commitment.ct_eq(&self.approval_commitment)) {
                    return invalid("the approval nonce does not open its commitment");
                }
                Some(ApprovalNonce(nonce))
            }
            _ => return invalid("the approval nonce does not match its stored state"),
        };
        LocalDevice {
            id: self.id,
            sealing: KeyPair {
                public: self.sealing,
                secret: secrets.sealing,
            },
            signing: KeyPair {
                public: self.signing,
                secret: secrets.signing,
            },
            approval_commitment: self.approval_commitment,
            approval_nonce,
            post_quantum: None,
        }
        .with_post_quantum_keys()
    }
}

/// Decodes a device document: `None` when it holds no device. Text that is
/// not a device document of this format, or a device record that does not
/// decode, is [`UnrecognisedDocument`]: refused and never overwritten
/// (§6.1).
pub fn decode_device_document(bytes: &[u8]) -> Result<Option<StoredDevice>, UnrecognisedDocument> {
    let value = parse_canonical(bytes).map_err(|_| UnrecognisedDocument)?;
    let fields = Fields::new(&value).map_err(|_| UnrecognisedDocument)?;
    fields
        .format(DEVICE_DOCUMENT_FORMAT)
        .map_err(|_| UnrecognisedDocument)?;
    let devices = fields
        .get("devices")
        .and_then(Value::as_array)
        .map_err(|_| UnrecognisedDocument)?;
    let device = match devices {
        [] => None,
        [device] => Some(StoredDevice::from_value(device).map_err(|_| UnrecognisedDocument)?),
        _ => return Err(UnrecognisedDocument),
    };
    let rebuilt = Value::object(vec![
        ("format", Some(Value::string(DEVICE_DOCUMENT_FORMAT))),
        (
            "devices",
            Some(Value::Array(
                device.iter().map(StoredDevice::value).collect(),
            )),
        ),
    ]);
    if rebuilt != value {
        return Err(UnrecognisedDocument);
    }
    Ok(device)
}

stored_row! {
    key_columns_value, key_columns_from for KeyColumns {
        public_key: "publicKey" => bytes,
        mechanism: "mechanism" => string,
        version: "version" => version("version range"),
        signing_public_key: "signingPublicKey" => bytes,
        signing_mechanism: "signingMechanism" => string,
        signing_version: "signingVersion" => version("version range"),
    }
}

/// A floor (§2.4, "Floors"; §6.3a) as stored: the account it is of, bound
/// to and signed by the device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FloorRecord {
    pub binding: Binding,
    pub account_id: String,
    pub floor: AccountFloor,
    pub signature: Vec<u8>,
}

impl FloorRecord {
    fn value(&self, signature: bool) -> Value {
        let floor = &self.floor;
        Value::object(vec![
            ("format", Some(Value::string(FLOOR_FORMAT))),
            ("binding", Some(self.binding.value())),
            ("account", Some(Value::string(&self.account_id))),
            ("through", Some(decimal(floor.through.0))),
            ("generation", Some(decimal(floor.generation))),
            ("rootId", Some(Value::string(&floor.root_id))),
            ("rootKeys", Some(key_columns_value(&floor.root_keys))),
            ("epochId", Some(Value::string(&floor.epoch_id))),
            ("epochPosition", Some(decimal(floor.epoch_position.0))),
            (
                "activeDevice",
                floor.active_device.as_deref().map(Value::string),
            ),
            (
                "signature",
                signature.then(|| Value::bytes(&self.signature)),
            ),
        ])
    }

    /// `B(format, record without signature)`: the bytes the device signs.
    pub fn signed_bytes(&self) -> ProtocolResult<Vec<u8>> {
        canonical::framed(FLOOR_FORMAT, self.value(false))
    }

    /// The stored record.
    pub fn encode(&self) -> ProtocolResult<Vec<u8>> {
        self.value(true).encode()
    }

    /// Decodes a stored floor record; another format, or text that is not
    /// the canonical encoding of a floor record, is an invalid record.
    pub fn decode(bytes: &[u8]) -> ProtocolResult<Self> {
        let value = parse_canonical(bytes)?;
        let fields = Fields::new(&value)?;
        fields.format(FLOOR_FORMAT)?;
        let decimal_field = |name| parse_decimal(fields.get(name)?);
        let record = Self {
            binding: Binding::from_value(fields.get("binding")?)?,
            account_id: fields.string("account")?,
            floor: AccountFloor {
                through: Position(decimal_field("through")?),
                generation: decimal_field("generation")?,
                root_id: fields.string("rootId")?,
                root_keys: key_columns_from(fields.get("rootKeys")?)?,
                epoch_id: fields.string("epochId")?,
                epoch_position: Position(decimal_field("epochPosition")?),
                active_device: match value.field("activeDevice") {
                    None => None,
                    Some(device) => Some(device.as_str()?.to_owned()),
                },
            },
            signature: fields.bytes("signature")?,
        };
        ensure_canonical(&value, &record.value(true))?;
        Ok(record)
    }
}

impl StoreOwner<'_> {
    /// The floor record of `account_id`'s `floor`, signed by the device and
    /// verified again.
    pub fn seal_floor(
        &self,
        account_id: &str,
        floor: &AccountFloor,
    ) -> ProtocolResult<FloorRecord> {
        let mut record = FloorRecord {
            binding: self.binding()?,
            account_id: account_id.to_owned(),
            floor: floor.clone(),
            signature: Vec::new(),
        };
        record.signature = self.sign(&record.signed_bytes()?)?;
        Ok(record)
    }

    /// The floor of `account_id` a stored record holds, if it passes its
    /// checks: this device's binding, the account it is stored for, and the
    /// device's signature. A record that fails is skipped and reported; a
    /// provider failure fails the load.
    pub fn load_floor(
        &self,
        account_id: &str,
        record: &FloorRecord,
    ) -> ProtocolResult<Result<AccountFloor, Rejection>> {
        check_floor(
            self.registry,
            &self.device.signing.public,
            &self.binding()?,
            account_id,
            record,
        )
    }
}

/// Checks multiple floor records for the same device, computing its binding once.
pub struct FloorVerifier<'a> {
    registry: &'a Registry,
    signing: PublicKey,
    binding: Binding,
}

impl<'a> FloorVerifier<'a> {
    pub fn new(
        registry: &'a Registry,
        domain: &AppDomain,
        account_id: &str,
        device: &LocalDevice,
    ) -> ProtocolResult<Self> {
        let owner = StoreOwner {
            registry,
            domain,
            account_id,
            device,
        };
        Ok(Self {
            registry,
            signing: device.signing.public.clone(),
            binding: owner.binding()?,
        })
    }

    pub fn load_floor(
        &self,
        account_id: &str,
        record: &FloorRecord,
    ) -> ProtocolResult<Result<AccountFloor, Rejection>> {
        check_floor(
            self.registry,
            &self.signing,
            &self.binding,
            account_id,
            record,
        )
    }
}

fn check_floor(
    registry: &Registry,
    signing: &PublicKey,
    binding: &Binding,
    account_id: &str,
    record: &FloorRecord,
) -> ProtocolResult<Result<AccountFloor, Rejection>> {
    if record.binding != *binding || record.account_id != account_id {
        return Ok(Err(Rejection::Binding));
    }
    if let Err(reason) = verify_stored_signature(
        registry,
        signing,
        &record.signed_bytes()?,
        &record.signature,
    )? {
        return Ok(Err(reason));
    }
    Ok(Ok(record.floor.clone()))
}

/// How far this device verified a space's chain (§6.2), as stored beside
/// the held-key document: bound to and signed by the device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldChainRecord {
    pub binding: Binding,
    pub root_id: String,
    /// The number of successors the record covers.
    pub depth: u64,
    /// The lineage prefix hash of the root and those successors.
    pub prefix: String,
    /// The position of the root, then of each successor.
    pub positions: Vec<Position>,
    /// The signing mechanisms the verifier routed, by ID then version.
    pub mechanisms: Vec<MechanismId>,
    /// The stages the verifier judged accounts under (§2.13).
    pub stage: StageHistory,
    pub signature: Vec<u8>,
}

/// A stage as a held-chain record stores it: its name, and its cuts as
/// decimal strings.
fn stage_value(stage: &ClassicalKeys) -> Value {
    let name = ("name", Some(Value::string(stage.as_str())));
    match *stage {
        ClassicalKeys::Accept => Value::object(vec![name]),
        ClassicalKeys::UnpublishedOnly { from } => {
            Value::object(vec![name, ("from", Some(decimal(from.0)))])
        }
        ClassicalKeys::Refuse {
            unpublished_from,
            from,
        } => Value::object(vec![
            name,
            ("unpublishedFrom", Some(decimal(unpublished_from.0))),
            ("from", Some(decimal(from.0))),
        ]),
    }
}

fn parse_stage(value: &Value) -> ProtocolResult<ClassicalKeys> {
    let fields = Fields::new(value)?;
    let at = |name: &str| Ok::<_, ProtocolError>(Position(parse_decimal(fields.get(name)?)?));
    Ok(match fields.string("name")?.as_str() {
        "accept" => ClassicalKeys::Accept,
        "unpublished-only" => ClassicalKeys::UnpublishedOnly { from: at("from")? },
        "refuse" => ClassicalKeys::Refuse {
            unpublished_from: at("unpublishedFrom")?,
            from: at("from")?,
        },
        _ => return invalid("an unknown classical-keys stage"),
    })
}

fn stage_history_value(stage: &StageHistory) -> Value {
    Value::object(vec![
        ("current", Some(stage_value(&stage.current))),
        (
            "earlier",
            Some(Value::Array(
                stage
                    .earlier
                    .iter()
                    .map(|earlier| {
                        Value::object(vec![
                            ("stage", Some(stage_value(&earlier.stage))),
                            ("until", Some(decimal(earlier.until.0))),
                        ])
                    })
                    .collect(),
            )),
        ),
    ])
}

fn parse_stage_history(value: &Value) -> ProtocolResult<StageHistory> {
    let fields = Fields::new(value)?;
    Ok(StageHistory {
        current: parse_stage(fields.get("current")?)?,
        earlier: fields
            .get("earlier")?
            .as_array()?
            .iter()
            .map(|earlier| {
                let fields = Fields::new(earlier)?;
                Ok(EarlierStage {
                    stage: parse_stage(fields.get("stage")?)?,
                    until: Position(parse_decimal(fields.get("until")?)?),
                })
            })
            .collect::<ProtocolResult<_>>()?,
    })
}

impl HeldChainRecord {
    fn value(&self, signature: bool) -> Value {
        Value::object(vec![
            ("format", Some(Value::string(HELD_CHAIN_FORMAT))),
            ("binding", Some(self.binding.value())),
            ("rootId", Some(Value::string(&self.root_id))),
            ("depth", Some(decimal(self.depth))),
            ("prefix", Some(Value::string(&self.prefix))),
            (
                "positions",
                Some(Value::Array(
                    self.positions
                        .iter()
                        .map(|position| decimal(position.0))
                        .collect(),
                )),
            ),
            (
                "mechanisms",
                Some(Value::Array(
                    self.mechanisms
                        .iter()
                        .map(|mechanism| {
                            Value::object(vec![
                                ("id", Some(Value::string(&mechanism.id))),
                                ("version", Some(Value::Number(mechanism.version.into()))),
                            ])
                        })
                        .collect(),
                )),
            ),
            ("stage", Some(stage_history_value(&self.stage))),
            (
                "signature",
                signature.then(|| Value::bytes(&self.signature)),
            ),
        ])
    }

    /// `B(format, record without signature)`: the bytes the device signs.
    pub fn signed_bytes(&self) -> ProtocolResult<Vec<u8>> {
        canonical::framed(HELD_CHAIN_FORMAT, self.value(false))
    }

    /// The stored record.
    pub fn encode(&self) -> ProtocolResult<Vec<u8>> {
        self.value(true).encode()
    }

    /// Decodes a stored held-chain record; another format, or text that is
    /// not the canonical encoding of one, is an invalid record.
    pub fn decode(bytes: &[u8]) -> ProtocolResult<Self> {
        let value = parse_canonical(bytes)?;
        let fields = Fields::new(&value)?;
        fields.format(HELD_CHAIN_FORMAT)?;
        let record = Self {
            binding: Binding::from_value(fields.get("binding")?)?,
            root_id: fields.string("rootId")?,
            depth: parse_decimal(fields.get("depth")?)?,
            prefix: fields.string("prefix")?,
            positions: fields
                .get("positions")?
                .as_array()?
                .iter()
                .map(|position| parse_decimal(position).map(Position))
                .collect::<ProtocolResult<_>>()?,
            mechanisms: fields
                .get("mechanisms")?
                .as_array()?
                .iter()
                .map(|mechanism| {
                    let fields = Fields::new(mechanism)?;
                    Ok(MechanismId::new(
                        fields.string("id")?,
                        fields.version("version", "version range")?,
                    ))
                })
                .collect::<ProtocolResult<_>>()?,
            stage: parse_stage_history(fields.get("stage")?)?,
            signature: fields.bytes("signature")?,
        };
        ensure_canonical(&value, &record.value(true))?;
        Ok(record)
    }
}

impl StoreOwner<'_> {
    /// The held-chain record of `prefix`, signed by the device and verified
    /// again. A prefix verified in another application domain than this
    /// store's is [`ProtocolError::InconsistentEvidence`]: loading a record
    /// gives it this store's domain, so a record carries only a prefix
    /// verified in it.
    pub fn seal_held_chain(&self, prefix: &VerifiedPrefix) -> ProtocolResult<HeldChainRecord> {
        if *prefix.application() != self.domain.account(&prefix.root().row.creator_account_id)? {
            return Err(ProtocolError::InconsistentEvidence);
        }
        let successors: Vec<_> = prefix
            .successors()
            .iter()
            .map(|successor| successor.row.clone())
            .collect();
        let mut record = HeldChainRecord {
            binding: self.binding()?,
            root_id: prefix.root().row.id.clone(),
            depth: successors.len() as u64,
            prefix: prefix_hash(&prefix.root().row, &successors)?,
            positions: std::iter::once(prefix.root().position)
                .chain(
                    prefix
                        .successors()
                        .iter()
                        .map(|successor| successor.position),
                )
                .collect(),
            mechanisms: prefix.signing_mechanisms().to_vec(),
            stage: prefix.stage().clone(),
            signature: Vec::new(),
        };
        record.signature = self.sign(&record.signed_bytes()?)?;
        Ok(record)
    }

    /// The verified prefix a stored record holds over the held lineage
    /// `root`, `successors`, if it passes its checks: this device's
    /// binding and signature, the lineage's root, a depth the lineage
    /// reaches, the lineage prefix of that depth hashing to the record's,
    /// and one strictly increasing position per version. A longer lineage
    /// is fine: an older runtime may have extended it. A provider failure
    /// fails.
    pub fn load_held_chain(
        &self,
        record: &HeldChainRecord,
        root: &SpaceRoot,
        successors: &[SpaceSuccessor],
    ) -> ProtocolResult<Result<VerifiedPrefix, Rejection>> {
        if record.binding != self.binding()? {
            return Ok(Err(Rejection::Binding));
        }
        if let Err(reason) = self.verify(&record.signed_bytes()?, &record.signature)? {
            return Ok(Err(reason));
        }
        if record.root_id != root.id {
            return Ok(Err(Rejection::RootMismatch));
        }
        let Some(covered) = usize::try_from(record.depth)
            .ok()
            .and_then(|depth| successors.get(..depth))
        else {
            return Ok(Err(Rejection::Depth));
        };
        if prefix_hash(root, covered)? != record.prefix {
            return Ok(Err(Rejection::Prefix));
        }
        let [root_position, positions @ ..] = record.positions.as_slice() else {
            return Ok(Err(Rejection::Malformed));
        };
        if positions.len() != covered.len() {
            return Ok(Err(Rejection::Malformed));
        }
        let prefix = VerifiedPrefix::from_stored(
            Accepted::new(*root_position, root.clone()),
            covered
                .iter()
                .zip(positions)
                .map(|(successor, position)| Accepted::new(*position, successor.clone()))
                .collect(),
            record.mechanisms.clone(),
            record.stage.clone(),
            self.domain.account(&root.creator_account_id)?,
        );
        Ok(prefix.ok_or(Rejection::Malformed))
    }
}

#[cfg(test)]
mod tests {
    //! In-crate: a record whose signature verifies but whose positions are
    //! wrong can only be made with the device's own signing, and a pinned
    //! encoding needs a device built from fixed randomness.

    use super::*;
    use crate::agility::MechanismConfig;
    use crate::conformance::FixedRandom;

    const ALICE: &str = "a11ce000-0000-5000-8000-00000000a11c";

    fn id(number: usize) -> String {
        format!("00000000-0000-4000-8000-{number:012x}")
    }

    struct Alice {
        domain: AppDomain,
        registry: Registry,
        device: LocalDevice,
    }

    impl Alice {
        fn new(seed: u8) -> Self {
            let mut rng = FixedRandom((0..=255u8).cycle().skip(seed.into()).take(65_536).collect());
            let domain = AppDomain::new(&id(1), Some("dev")).unwrap();
            let registry = Registry::builtin();
            let suite = registry.select(&MechanismConfig::default()).unwrap();
            let mut device =
                LocalDevice::generate(&suite, &registry, &domain.account(ALICE).unwrap(), &mut rng)
                    .unwrap();
            device.signing = suite.signature.derive_key_pair(&[seed; 32]).unwrap();
            Self {
                domain,
                registry,
                device,
            }
        }

        fn owner(&self) -> StoreOwner<'_> {
            StoreOwner {
                registry: &self.registry,
                domain: &self.domain,
                account_id: ALICE,
                device: &self.device,
            }
        }
    }

    /// The root and `depth` successors, each naming the previous version.
    fn lineage(depth: usize) -> (SpaceRoot, Vec<SpaceSuccessor>) {
        let root = SpaceRoot {
            id: id(2),
            scope_id: id(3),
            identifier: id(4),
            creator_account_id: ALICE.into(),
            device_id: id(5),
            account_epoch_id: id(6),
            epoch_id: id(1000),
            mechanism: "jazz.wrap.xchacha20poly1305".into(),
            version: 1,
            verification: vec![1],
            account_envelope: vec![2],
            signature: vec![3],
        };
        let successors = (1..=depth)
            .map(|depth| SpaceSuccessor {
                id: id(100 + depth),
                scope_id: root.scope_id.clone(),
                identifier: root.identifier.clone(),
                predecessor: id(1000 + depth - 1),
                history_epoch_id: id(1000 + depth - 1),
                epoch_id: id(1000 + depth),
                author_account_id: ALICE.into(),
                author_device_id: id(5),
                author_epoch_id: id(6),
                verification: vec![4],
                history: vec![5],
                account_envelope: vec![6],
                signature: vec![7],
            })
            .collect();
        (root, successors)
    }

    fn prefix(root: &SpaceRoot, successors: &[SpaceSuccessor], alice: &Alice) -> VerifiedPrefix {
        VerifiedPrefix::from_stored(
            Accepted::new(Position(3), root.clone()),
            successors
                .iter()
                .enumerate()
                .map(|(depth, successor)| {
                    Accepted::new(Position(10 * (depth as u64 + 1)), successor.clone())
                })
                .collect(),
            alice.registry.signing_mechanisms(),
            // A stage lowered back to `accept`, so the record holds each
            // kind of stage field.
            StageHistory {
                current: ClassicalKeys::Accept,
                earlier: vec![EarlierStage {
                    stage: ClassicalKeys::Refuse {
                        unpublished_from: Position(2),
                        from: Position(4),
                    },
                    until: Position(8),
                }],
            },
            alice.domain.account(&root.creator_account_id).unwrap(),
        )
        .unwrap()
    }

    /// Contract: a held-chain record is the canonical JSON of §6.2,
    /// positions as decimal strings, signed by the device that keeps it;
    /// these bytes are what a first-release runtime never loads (it reads
    /// only `held-` and `floor-` documents) and a later one must keep
    /// loading. The signature can be recomputed outside Rust from the
    /// signing seed `[7; 32]`.
    #[test]
    fn held_chain_records_are_pinned() {
        let alice = Alice::new(7);
        let owner = alice.owner();
        let (root, successors) = lineage(2);
        let verified = prefix(&root, &successors, &alice);
        let record = owner.seal_held_chain(&verified).unwrap();
        let encoded = record.encode().unwrap();
        let fixture = include_bytes!("fixtures/held-chain-v1.json");
        if encoded != fixture {
            std::fs::write(std::env::temp_dir().join("held-chain-v1.json"), &encoded).unwrap();
        }
        assert_eq!(
            std::str::from_utf8(&encoded).unwrap(),
            std::str::from_utf8(fixture).unwrap()
        );
        let decoded = HeldChainRecord::decode(fixture).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(
            owner.load_held_chain(&decoded, &root, &successors).unwrap(),
            Ok(verified)
        );

        let text = std::str::from_utf8(fixture).unwrap();
        for refused in [
            text.replace("\"depth\":\"2\"", "\"depth\":2"),
            text.replace("\"depth\":\"2\"", "\"depth\":\"02\""),
            text.replace("held-chain-v1", "held-chain-v2"),
            text.replace("{\"binding\"", "{ \"binding\""),
            text.replace("\"positions\":[\"3\"", "\"positions\":[3"),
            text.replace("\"version\":1", "\"version\":01"),
        ] {
            assert_ne!(refused, text, "each case changes the record");
            assert!(
                HeldChainRecord::decode(refused.as_bytes()).is_err(),
                "{refused}"
            );
        }
    }

    /// Contract: a stored record is used only by the device that signed
    /// it, unaltered, over a lineage whose root it names and whose prefix
    /// of its depth hashes to its own, with one strictly increasing
    /// position per version. Any other record is skipped (rejected, not an
    /// error). A longer lineage is fine: an older runtime may have extended
    /// it.
    ///
    /// ```text
    /// alice's device ──seal──► record ──load(lineage)──► prefix
    ///                            ├── any flipped byte ──✗
    ///                            ├── bob's device ──✗ binding
    ///                            ├── another root ──✗ root
    ///                            ├── changed row ──✗ prefix
    ///                            ├── shorter lineage ──✗ depth
    ///                            └── positions out of order ──✗ malformed
    /// ```
    #[test]
    fn held_chain_records_load_only_for_their_device_and_lineage() {
        let alice = Alice::new(7);
        let owner = alice.owner();
        let (root, successors) = lineage(3);
        let verified = prefix(&root, &successors[..2], &alice);
        let record = owner.seal_held_chain(&verified).unwrap();
        let load = |record: &HeldChainRecord, root: &SpaceRoot, successors: &[SpaceSuccessor]| {
            owner.load_held_chain(record, root, successors).unwrap()
        };
        assert_eq!(load(&record, &root, &successors), Ok(verified.clone()));
        assert_eq!(load(&record, &root, &successors[..2]), Ok(verified));

        let encoded = record.encode().unwrap();
        for index in 0..encoded.len() {
            let mut flipped = encoded.clone();
            flipped[index] ^= 1;
            if let Ok(decoded) = HeldChainRecord::decode(&flipped) {
                assert!(load(&decoded, &root, &successors).is_err(), "byte {index}");
            }
        }

        let bob = Alice::new(8);
        assert_eq!(
            bob.owner()
                .load_held_chain(&record, &root, &successors)
                .unwrap(),
            Err(Rejection::Binding)
        );
        let mut other_root = root.clone();
        other_root.id = id(9);
        assert_eq!(
            load(&record, &other_root, &successors),
            Err(Rejection::RootMismatch)
        );
        let mut changed = successors.clone();
        changed[0].history = vec![8];
        assert_eq!(load(&record, &root, &changed), Err(Rejection::Prefix));
        let mut changed_root = root.clone();
        changed_root.account_envelope = vec![8];
        assert_eq!(
            load(&record, &changed_root, &successors),
            Err(Rejection::Prefix)
        );
        assert_eq!(
            load(&record, &root, &successors[..1]),
            Err(Rejection::Depth)
        );

        let resealed = |change: &dyn Fn(&mut HeldChainRecord)| {
            let mut altered = record.clone();
            change(&mut altered);
            altered.signature = owner.sign(&altered.signed_bytes().unwrap()).unwrap();
            load(&altered, &root, &successors)
        };
        assert_eq!(
            resealed(&|record| record.positions.swap(1, 2)),
            Err(Rejection::Malformed)
        );
        assert_eq!(
            resealed(&|record| record.positions[2] = record.positions[1]),
            Err(Rejection::Malformed)
        );
        assert_eq!(
            resealed(&|record| {
                record.positions.pop();
            }),
            Err(Rejection::Malformed)
        );
        assert_eq!(
            resealed(&|record| record.positions.clear()),
            Err(Rejection::Malformed)
        );
    }

    /// Contract: a prefix verified in another application domain than the
    /// store's is never sealed: loading a record gives it the store's
    /// domain, so sealing it would relabel the prefix.
    #[test]
    fn a_prefix_from_another_domain_is_not_sealed() {
        let alice = Alice::new(7);
        let (root, successors) = lineage(2);
        let elsewhere = Alice {
            domain: AppDomain::new(&id(1), Some("prod")).unwrap(),
            ..Alice::new(7)
        };
        let verified = prefix(&root, &successors, &elsewhere);
        assert_eq!(
            alice.owner().seal_held_chain(&verified).err(),
            Some(ProtocolError::InconsistentEvidence)
        );
        assert!(elsewhere.owner().seal_held_chain(&verified).is_ok());
    }
}
