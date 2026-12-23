//! The records of a held-key document and their byte encoding
//! (`E2EE_PROTOCOL.md` §6.1, §6.2).
//!
//! ```text
//! held-key document: { format: "jazz-e2ee-held-space-v1", revision: n,
//!                      lineage: <lineage record>, keys: [held-key record …],
//!                      verification?: [depth, tag] }
//! lineage record:    { format: "jazz-e2ee-held-lineage-v1", binding, root,
//!                      successors: [ … ], signature }
//! held-key record:   { format: "jazz-e2ee-held-key-v3", binding, rootId,
//!                      epochId, depth: "<decimal>", prefix,
//!                      unpublished?: { transaction }, refused?: true,
//!                      envelope, signature }
//! ```
//!
//! Every value is canonical JSON ([`super::super::canonical`]); `B(f, x) =
//! UTF8(json(canonical([f, x])))`. Stored root and successor rows are
//! objects of their §1.3 columns plus `id`, bytes as arrays. A decoder
//! rebuilds each record and refuses input whose canonical encoding differs;
//! a document is decoded record by record, so such a record is skipped on
//! its own.

use sha2::{Digest, Sha256};

use crate::agility::{MechanismId, PublicKey};
use crate::primitives::hash::sha256;

use super::super::canonical::{
    self, MAX_SAFE_INTEGER, Part, Reader, Ref, Value, invalid, parse_canonical,
};
use super::super::error::{ProtocolError, ProtocolResult};
use super::super::records::space::{SpaceRoot, SpaceSuccessor};

/// The format of a held-key document (one per space root).
pub const DOCUMENT_FORMAT: &str = "jazz-e2ee-held-space-v1";
/// The format of a lineage record.
pub const LINEAGE_FORMAT: &str = "jazz-e2ee-held-lineage-v1";
/// The format of a held-key record.
pub const KEY_FORMAT: &str = "jazz-e2ee-held-key-v3";
/// The format `B` names in the device hash.
pub const DEVICE_HASH_FORMAT: &str = "jazz-e2ee-held-device-v1";
/// The format `B` names in the lineage prefix hash.
pub const PREFIX_FORMAT: &str = "jazz-e2ee-held-prefix-v1";

#[cfg(test)]
std::thread_local! {
    pub(super) static PREFIX_ROWS_ENCODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Lowercase hex.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn mechanism_value(mechanism: &MechanismId) -> Value {
    Value::object(vec![
        ("id", Some(Value::string(&mechanism.id))),
        ("version", Some(Value::Number(mechanism.version.into()))),
    ])
}

/// `<device hash>`: `sha256hex(B("jazz-e2ee-held-device-v1", [publicKey,
/// signingPublicKey, envelopeMechanism, signingMechanism]))`, the public
/// keys as their raw bytes and each mechanism as `{ id, version }`.
pub fn device_hash(sealing: &PublicKey, signing: &PublicKey) -> ProtocolResult<String> {
    let bytes = canonical::framed(
        DEVICE_HASH_FORMAT,
        Value::Array(vec![
            Value::bytes(&sealing.bytes),
            Value::bytes(&signing.bytes),
            mechanism_value(&sealing.mechanism),
            mechanism_value(&signing.mechanism),
        ]),
    )?;
    Ok(hex(&sha256(&bytes)))
}

/// A stored row, encoded borrowed and read field by field: the fast path
/// of [`LineageRecord::decode`] and of hashing the lineage.
pub(super) trait Row: Sized {
    /// The row's canonical value, as the `Value` encoder writes it.
    fn borrowed(&self) -> Ref<'_>;
    /// The row's fields, in any order, each once and none other. Canonical
    /// form is the caller's check.
    fn read(reader: &mut Reader<'_>) -> ProtocolResult<Self>;
}

/// Declares the stored field names and codecs once for both directions.
macro_rules! stored_row {
    (
        $(#[$doc:meta])*
        $vis:vis $encode:ident, $decode:ident for $row:ident $(checked by $check:ident)? {
            $($field:ident: $name:literal => $codec:ident $(($error:literal))?),+ $(,)?
        }
    ) => {
        $(#[$doc])*
        $vis fn $encode(row: &$row) -> Value {
            Value::object(vec![
                $(($name, Some(stored_row!(@encode $codec, row.$field))),)+
            ])
        }

        $vis fn $decode(value: &Value) -> ProtocolResult<$row> {
            let fields = Fields::new(value)?;
            let row = $row {
                $($field: fields.$codec($name $(, $error)?)?,)+
            };
            $($check(value, &$encode(&row))?;)?
            Ok(row)
        }

        impl $crate::protocol::content::stored::Row for $row {
            fn borrowed(&self) -> $crate::protocol::canonical::Ref<'_> {
                $crate::protocol::canonical::Ref::object(vec![
                    $(($name, Some(stored_row!(@borrow $codec, self.$field))),)+
                ])
            }

            fn read(
                reader: &mut $crate::protocol::canonical::Reader<'_>,
            ) -> ProtocolResult<Self> {
                $(let mut $field = None;)+
                reader.object(|name, reader| {
                    match name {
                        $($name if $field.is_none() => {
                            $field = Some(stored_row!(@read reader, $codec $(($error))?));
                        })+
                        _ => return Err(ProtocolError::InvalidRecord("unexpected field")),
                    }
                    Ok(())
                })?;
                Ok($row {
                    $($field: $field.ok_or(ProtocolError::InvalidRecord("missing field"))?,)+
                })
            }
        }
    };
    (@encode version, $value:expr) => {
        Value::Number($value.into())
    };
    (@encode $codec:ident, $value:expr) => {
        Value::$codec(&$value)
    };
    (@borrow version, $value:expr) => {
        $crate::protocol::canonical::Ref::Number($value.into())
    };
    (@borrow $codec:ident, $value:expr) => {
        $crate::protocol::canonical::Ref::$codec(&$value)
    };
    (@read $reader:ident, version ($error:literal)) => {
        u32::try_from($reader.number()?).map_err(|_| ProtocolError::InvalidRecord($error))?
    };
    (@read $reader:ident, $codec:ident) => {
        $reader.$codec()?
    };
}

pub(super) use stored_row;

stored_row! {
    /// A stored space root row: its §1.3 columns plus `id`.
    pub(crate) root_value, root_from for SpaceRoot checked by ensure_canonical {
        id: "id" => string,
        scope_id: "scopeId" => string,
        identifier: "identifier" => string,
        creator_account_id: "creatorAccountId" => string,
        device_id: "deviceId" => string,
        account_epoch_id: "accountEpochId" => string,
        epoch_id: "epochId" => string,
        mechanism: "mechanism" => string,
        version: "version" => version("version out of range"),
        verification: "verification" => bytes,
        account_envelope: "accountEnvelope" => bytes,
        signature: "signature" => bytes,
    }
}

stored_row! {
    /// A stored space successor row: its §1.3 columns plus `id`.
    pub(crate) successor_value, successor_from for SpaceSuccessor checked by ensure_canonical {
        id: "id" => string,
        scope_id: "scopeId" => string,
        identifier: "identifier" => string,
        predecessor: "predecessor" => string,
        history_epoch_id: "historyEpochId" => string,
        epoch_id: "epochId" => string,
        author_account_id: "authorAccountId" => string,
        author_device_id: "authorDeviceId" => string,
        author_epoch_id: "authorEpochId" => string,
        verification: "verification" => bytes,
        history: "history" => bytes,
        account_envelope: "accountEnvelope" => bytes,
        signature: "signature" => bytes,
    }
}

/// Reads object fields of a decoded value; a missing field or one of
/// another type is an invalid record.
pub(super) struct Fields<'v>(&'v Value);

impl<'v> Fields<'v> {
    pub(super) fn new(value: &'v Value) -> ProtocolResult<Self> {
        match value {
            Value::Object(_) => Ok(Self(value)),
            _ => invalid("expected an object"),
        }
    }

    pub(super) fn get(&self, name: &str) -> ProtocolResult<&'v Value> {
        self.0
            .field(name)
            .ok_or(ProtocolError::InvalidRecord("missing field"))
    }

    pub(super) fn string(&self, name: &str) -> ProtocolResult<String> {
        Ok(self.get(name)?.as_str()?.to_owned())
    }

    pub(super) fn bytes(&self, name: &str) -> ProtocolResult<Vec<u8>> {
        self.get(name)?.as_bytes()
    }

    pub(super) fn version(&self, name: &str, error: &'static str) -> ProtocolResult<u32> {
        u32::try_from(self.get(name)?.as_number()?).map_err(|_| ProtocolError::InvalidRecord(error))
    }

    pub(super) fn format(&self, expected: &str) -> ProtocolResult<()> {
        if self.get("format")?.as_str()? == expected {
            Ok(())
        } else {
            invalid("another record format")
        }
    }
}

/// Fails unless `value` is exactly the canonical value of what was decoded
/// from it: no field more, none of another form.
pub(super) fn ensure_canonical(value: &Value, rebuilt: &Value) -> ProtocolResult<()> {
    if value == rebuilt {
        Ok(())
    } else {
        invalid("non-canonical record")
    }
}

/// `<lineage prefix hash>`: `sha256hex(B("jazz-e2ee-held-prefix-v1",
/// [root, [s₁, …, s_depth]]))`, `successors` being exactly the first
/// `depth` successors in chain order.
pub fn prefix_hash(root: &SpaceRoot, successors: &[SpaceSuccessor]) -> ProtocolResult<String> {
    let bytes = canonical::framed_ref(
        PREFIX_FORMAT,
        Ref::Array(vec![
            root.borrowed(),
            Ref::Array(successors.iter().map(Row::borrowed).collect()),
        ]),
    )?;
    #[cfg(test)]
    PREFIX_ROWS_ENCODED.set(PREFIX_ROWS_ENCODED.get() + successors.len() + 1);
    Ok(hex(&sha256(&bytes)))
}

/// Hashes the requested depths in ascending order, encoding each row once.
pub(super) fn prefix_hashes(
    root: &SpaceRoot,
    successors: &[SpaceSuccessor],
    depths: impl ExactSizeIterator<Item = usize>,
) -> ProtocolResult<Vec<String>> {
    if depths.len() == 0 {
        return Ok(Vec::new());
    }
    let (prefixes, _hashed_depth) =
        hash_prefixes(&root.borrowed().encode()?, depths, |depth, hash| {
            hash.update(successors[depth].borrowed().encode()?);
            Ok(())
        })?;
    #[cfg(test)]
    PREFIX_ROWS_ENCODED.set(PREFIX_ROWS_ENCODED.get() + _hashed_depth + 1);
    Ok(prefixes)
}

/// `<lineage prefix hash>` at each of `depths`, ascending, from the root's
/// encoding and `row`, which hashes the encoding of the successor at a
/// depth (0 for the first). Returns how many successors were hashed.
fn hash_prefixes(
    root: &[u8],
    depths: impl ExactSizeIterator<Item = usize>,
    mut row: impl FnMut(usize, &mut Sha256) -> ProtocolResult<()>,
) -> ProtocolResult<(Vec<String>, usize)> {
    let mut prefixes = Vec::with_capacity(depths.len());
    // B(format, [root, [successors]]), with the closing brackets added
    // only to the copy we finalize at each held depth.
    let mut hash = Sha256::new();
    hash.update(b"[");
    hash.update(Value::string(PREFIX_FORMAT).encode()?);
    hash.update(b",[");
    hash.update(root);
    hash.update(b",[");
    let mut hashed_depth = 0;
    for depth in depths {
        while hashed_depth < depth {
            if hashed_depth > 0 {
                hash.update(b",");
            }
            row(hashed_depth, &mut hash)?;
            hashed_depth += 1;
        }
        let mut prefix = hash.clone();
        prefix.update(b"]]]");
        prefixes.push(hex(&prefix.finalize()));
    }
    Ok((prefixes, hashed_depth))
}

/// A lineage's root and successor rows, each encoded once, from which a
/// seal writes the signed bytes, the prefix hashes and the document.
pub(super) struct EncodedLineage {
    root: Vec<u8>,
    successors: Vec<Vec<u8>>,
}

impl EncodedLineage {
    pub(super) fn new(root: &SpaceRoot, successors: &[SpaceSuccessor]) -> ProtocolResult<Self> {
        Ok(Self {
            root: root.borrowed().encode()?,
            successors: successors
                .iter()
                .map(|row| row.borrowed().encode())
                .collect::<ProtocolResult<_>>()?,
        })
    }

    /// The lineage record of these rows, with `signature` if given.
    pub(super) fn record<'a>(
        &'a self,
        binding: &'a Binding,
        signature: Option<&'a [u8]>,
    ) -> Ref<'a> {
        lineage_value(
            binding,
            Ref::Encoded(&self.root),
            self.successors
                .iter()
                .map(|row| Ref::Encoded(row))
                .collect(),
            signature,
        )
    }

    /// [`LineageRecord::signed_bytes`] of these rows.
    pub(super) fn signed_bytes(&self, binding: &Binding) -> ProtocolResult<Vec<u8>> {
        canonical::framed_ref(LINEAGE_FORMAT, self.record(binding, None))
    }

    /// [`prefix_hashes`] of these rows.
    pub(super) fn prefix_hashes(
        &self,
        depths: impl ExactSizeIterator<Item = usize>,
    ) -> ProtocolResult<Vec<String>> {
        hash_prefixes(&self.root, depths, |depth, hash| {
            hash.update(&self.successors[depth]);
            Ok(())
        })
        .map(|(prefixes, _)| prefixes)
    }
}

/// The lineage record's value: what [`LineageRecord`] encodes and signs.
fn lineage_value<'a>(
    binding: &'a Binding,
    root: Ref<'a>,
    successors: Vec<Ref<'a>>,
    signature: Option<&'a [u8]>,
) -> Ref<'a> {
    Ref::object(vec![
        ("format", Some(Ref::string(LINEAGE_FORMAT))),
        ("binding", Some(binding.borrowed())),
        ("root", Some(root)),
        ("successors", Some(Ref::Array(successors))),
        ("signature", signature.map(Ref::bytes)),
    ])
}

/// A held-key document's value: what [`HeldDocument::encode`] writes.
pub(super) fn document_value<'a>(
    revision: u64,
    lineage: Ref<'a>,
    keys: &'a [HeldKeyRecord],
) -> ProtocolResult<Ref<'a>> {
    if revision > MAX_SAFE_INTEGER {
        return invalid("revision beyond the safe integer range");
    }
    Ok(Ref::object(vec![
        ("format", Some(Ref::string(DOCUMENT_FORMAT))),
        ("revision", Some(Ref::Number(revision))),
        ("lineage", Some(lineage)),
        (
            "keys",
            Some(Ref::Array(
                keys.iter().map(|key| key.borrowed(true, true)).collect(),
            )),
        ),
    ]))
}

/// What a record is bound to: `{ application: Dₐ(self), device: deviceId,
/// keys: <device hash> }`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub application: String,
    pub device: String,
    pub keys: String,
}

impl Binding {
    pub(super) fn value(&self) -> Value {
        Value::object(vec![
            ("application", Some(Value::string(&self.application))),
            ("device", Some(Value::string(&self.device))),
            ("keys", Some(Value::string(&self.keys))),
        ])
    }

    fn borrowed(&self) -> Ref<'_> {
        Ref::object(vec![
            ("application", Some(Ref::string(&self.application))),
            ("device", Some(Ref::string(&self.device))),
            ("keys", Some(Ref::string(&self.keys))),
        ])
    }

    fn read(reader: &mut Reader<'_>) -> ProtocolResult<Self> {
        let (mut application, mut device, mut keys) = (None, None, None);
        reader.object(|name, reader| {
            let field = match name {
                "application" => &mut application,
                "device" => &mut device,
                "keys" => &mut keys,
                _ => return invalid("unexpected field"),
            };
            if field.replace(reader.string()?).is_some() {
                return invalid("repeated field");
            }
            Ok(())
        })?;
        let missing = || ProtocolError::InvalidRecord("missing field");
        Ok(Self {
            application: application.ok_or_else(missing)?,
            device: device.ok_or_else(missing)?,
            keys: keys.ok_or_else(missing)?,
        })
    }

    pub(super) fn from_value(value: &Value) -> ProtocolResult<Self> {
        let fields = Fields::new(value)?;
        Ok(Self {
            application: fields.string("application")?,
            device: fields.string("device")?,
            keys: fields.string("keys")?,
        })
    }
}

/// The lineage record: the space root and its successors, in chain order,
/// as far as the deepest held epoch, signed by the device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageRecord {
    pub binding: Binding,
    pub root: SpaceRoot,
    pub successors: Vec<SpaceSuccessor>,
    pub signature: Vec<u8>,
}

impl LineageRecord {
    fn value(&self, signature: bool) -> Value {
        Value::object(vec![
            ("format", Some(Value::string(LINEAGE_FORMAT))),
            ("binding", Some(self.binding.value())),
            ("root", Some(root_value(&self.root))),
            (
                "successors",
                Some(Value::Array(
                    self.successors.iter().map(successor_value).collect(),
                )),
            ),
            (
                "signature",
                signature.then(|| Value::bytes(&self.signature)),
            ),
        ])
    }

    /// [`Self::value`], borrowed: the same encoding without a node per byte.
    fn borrowed(&self, signature: bool) -> Ref<'_> {
        lineage_value(
            &self.binding,
            self.root.borrowed(),
            self.successors.iter().map(Row::borrowed).collect(),
            signature.then_some(self.signature.as_slice()),
        )
    }

    /// `B(format, record without signature)`: the bytes the device signs.
    pub fn signed_bytes(&self) -> ProtocolResult<Vec<u8>> {
        canonical::framed_ref(LINEAGE_FORMAT, self.borrowed(false))
    }

    /// The stored record.
    pub fn encode(&self) -> ProtocolResult<Vec<u8>> {
        self.borrowed(true).encode()
    }

    /// Decodes a stored record, refusing input whose canonical encoding
    /// differs. Reads the fields straight into the record and accepts it
    /// only if it encodes to exactly `bytes`, which holds exactly when the
    /// generic decoder accepts `bytes` as this record; anything else is
    /// left to the generic decoder, so its errors are unchanged.
    pub fn decode(bytes: &[u8]) -> ProtocolResult<Self> {
        match Self::read_canonical(bytes) {
            Some((record, length)) if length == bytes.len() => Ok(record),
            _ => Self::from_value(&parse_canonical(bytes)?),
        }
    }

    /// The record whose canonical encoding `bytes` starts with, and that
    /// encoding's length; `None` if `bytes` does not start with one.
    fn read_canonical(bytes: &[u8]) -> Option<(Self, usize)> {
        let mut reader = Reader::new(bytes);
        let record = Self::read(&mut reader).ok()?;
        let length = reader.position();
        record
            .borrowed(true)
            .encodes_as(&bytes[..length])
            .then_some((record, length))
    }

    /// The fields of a record, from the start of `reader`'s bytes.
    fn read(reader: &mut Reader<'_>) -> ProtocolResult<Self> {
        let (mut binding, mut format, mut root, mut successors, mut signature) =
            (None, false, None, None, None);
        reader.object(|name, reader| {
            match name {
                "binding" if binding.is_none() => binding = Some(Binding::read(reader)?),
                "format" if !format => {
                    if reader.string()? != LINEAGE_FORMAT {
                        return invalid("another record format");
                    }
                    format = true;
                }
                "root" if root.is_none() => root = Some(SpaceRoot::read(reader)?),
                "signature" if signature.is_none() => signature = Some(reader.bytes()?),
                "successors" if successors.is_none() => {
                    let mut rows = Vec::new();
                    reader.array(|reader| {
                        rows.push(SpaceSuccessor::read(reader)?);
                        Ok(())
                    })?;
                    successors = Some(rows);
                }
                _ => return invalid("unexpected field"),
            }
            Ok(())
        })?;
        let missing = || ProtocolError::InvalidRecord("missing field");
        if !format {
            return Err(missing());
        }
        Ok(Self {
            binding: binding.ok_or_else(missing)?,
            root: root.ok_or_else(missing)?,
            successors: successors.ok_or_else(missing)?,
            signature: signature.ok_or_else(missing)?,
        })
    }

    fn from_value(value: &Value) -> ProtocolResult<Self> {
        let fields = Fields::new(value)?;
        fields.format(LINEAGE_FORMAT)?;
        let record = Self {
            binding: Binding::from_value(fields.get("binding")?)?,
            root: root_from(fields.get("root")?)?,
            successors: fields
                .get("successors")?
                .as_array()?
                .iter()
                .map(successor_from)
                .collect::<ProtocolResult<_>>()?,
            signature: fields.bytes("signature")?,
        };
        ensure_canonical(value, &record.value(true))?;
        Ok(record)
    }
}

/// One held version, sealed to and signed by the device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldKeyRecord {
    pub binding: Binding,
    pub root_id: String,
    pub epoch_id: String,
    /// The version's depth in the chain (root = 0), a decimal string.
    pub depth: u64,
    /// `<lineage prefix hash>` of the lineage up to this depth.
    pub prefix: String,
    /// The durable transaction identity of a creation not yet accepted.
    pub unpublished: Option<String>,
    pub refused: bool,
    pub envelope: Vec<u8>,
    pub signature: Vec<u8>,
}

impl HeldKeyRecord {
    fn value(&self, envelope: bool, signature: bool) -> Value {
        Value::object(vec![
            ("format", Some(Value::string(KEY_FORMAT))),
            ("binding", Some(self.binding.value())),
            ("rootId", Some(Value::string(&self.root_id))),
            ("epochId", Some(Value::string(&self.epoch_id))),
            ("depth", Some(Value::String(self.depth.to_string()))),
            ("prefix", Some(Value::string(&self.prefix))),
            (
                "unpublished",
                self.unpublished.as_ref().map(|transaction| {
                    Value::object(vec![("transaction", Some(Value::string(transaction)))])
                }),
            ),
            ("refused", self.refused.then_some(Value::Bool(true))),
            ("envelope", envelope.then(|| Value::bytes(&self.envelope))),
            (
                "signature",
                signature.then(|| Value::bytes(&self.signature)),
            ),
        ])
    }

    /// [`Self::value`], borrowed: the same encoding without a node per byte.
    fn borrowed(&self, envelope: bool, signature: bool) -> Ref<'_> {
        Ref::object(vec![
            ("format", Some(Ref::string(KEY_FORMAT))),
            ("binding", Some(self.binding.borrowed())),
            ("rootId", Some(Ref::string(&self.root_id))),
            ("epochId", Some(Ref::string(&self.epoch_id))),
            ("depth", Some(Ref::Decimal(self.depth))),
            ("prefix", Some(Ref::string(&self.prefix))),
            (
                "unpublished",
                self.unpublished.as_ref().map(|transaction| {
                    Ref::object(vec![("transaction", Some(Ref::string(transaction)))])
                }),
            ),
            ("refused", self.refused.then_some(Ref::Bool(true))),
            ("envelope", envelope.then(|| Ref::bytes(&self.envelope))),
            ("signature", signature.then(|| Ref::bytes(&self.signature))),
        ])
    }

    /// `B(format, body)`, `body` the record without envelope and signature:
    /// the context the key is sealed with.
    pub fn body_bytes(&self) -> ProtocolResult<Vec<u8>> {
        canonical::framed(KEY_FORMAT, self.value(false, false))
    }

    /// `B(format, body + envelope)`: the bytes the device signs.
    pub fn signed_bytes(&self) -> ProtocolResult<Vec<u8>> {
        canonical::framed(KEY_FORMAT, self.value(true, false))
    }

    /// The stored record.
    pub fn encode(&self) -> ProtocolResult<Vec<u8>> {
        self.value(true, true).encode()
    }

    pub fn decode(bytes: &[u8]) -> ProtocolResult<Self> {
        Self::from_value(&parse_canonical(bytes)?)
    }

    fn from_value(value: &Value) -> ProtocolResult<Self> {
        let fields = Fields::new(value)?;
        fields.format(KEY_FORMAT)?;
        let depth = fields.get("depth")?.as_str()?;
        let unpublished = match value.field("unpublished") {
            None => None,
            Some(unpublished) => Some(Fields::new(unpublished)?.string("transaction")?),
        };
        let refused = match value.field("refused") {
            None => false,
            Some(Value::Bool(true)) => true,
            Some(_) => return invalid("refused is true when present"),
        };
        let record = Self {
            binding: Binding::from_value(fields.get("binding")?)?,
            root_id: fields.string("rootId")?,
            epoch_id: fields.string("epochId")?,
            depth: depth
                .parse()
                .map_err(|_| ProtocolError::InvalidRecord("depth is not a decimal"))?,
            prefix: fields.string("prefix")?,
            unpublished,
            refused,
            envelope: fields.bytes("envelope")?,
            signature: fields.bytes("signature")?,
        };
        ensure_canonical(value, &record.value(true, true))?;
        Ok(record)
    }
}

/// The records and removal counter of one held-key document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldDocument {
    /// Advanced by the store on every removal, so in-flight reads notice
    /// and retry (§6.4).
    pub revision: u64,
    pub lineage: LineageRecord,
    pub keys: Vec<HeldKeyRecord>,
}

impl HeldDocument {
    pub fn encode(&self) -> ProtocolResult<Vec<u8>> {
        document_value(self.revision, self.lineage.borrowed(true), &self.keys)?.encode()
    }
}

/// A stored document whose records were decoded one by one: a record that
/// does not decode is `None`, to be skipped and reported, without failing
/// the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedDocument {
    pub revision: u64,
    pub lineage: Option<LineageRecord>,
    pub keys: Vec<Option<HeldKeyRecord>>,
}

impl From<HeldDocument> for DecodedDocument {
    fn from(document: HeldDocument) -> Self {
        Self {
            revision: document.revision,
            lineage: Some(document.lineage),
            keys: document.keys.into_iter().map(Some).collect(),
        }
    }
}

/// A stored value that is not a held-key document of this format: refused,
/// and never overwritten (§6.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("Unrecognised E2EE held-key document")]
pub struct UnrecognisedDocument;

/// Decodes a stored held-key document. Each record is decoded on its
/// own: a record that does not decode, or is not in canonical form, is
/// `None`, to be skipped and reported (§6.2), and the others still load.
/// The document itself must be canonical around its records: text that is
/// not JSON of the store's shapes, an envelope in another form (whitespace,
/// key order, number form), another format, or fields other than
/// `format`, `revision`, `lineage`, `keys` and optional `verification`, is
/// [`UnrecognisedDocument`]. This entry point does not trust verification.
pub fn decode_document(bytes: &[u8]) -> Result<DecodedDocument, UnrecognisedDocument> {
    decode_stored_document(bytes).map(|(document, _, _)| document)
}

pub(super) fn encode_verified_document(
    body: &[u8],
    depth: u64,
    tag: &[u8; 32],
) -> ProtocolResult<Vec<u8>> {
    let verification = Value::Array(vec![Value::Number(depth), Value::bytes(tag)]).encode()?;
    let mut bytes = Vec::with_capacity(body.len() + verification.len() + 17);
    bytes.extend_from_slice(body);
    bytes.extend_from_slice(b",\"verification\":");
    bytes.extend_from_slice(&verification);
    bytes.push(b'}');
    Ok(bytes)
}

pub(super) type DocumentVerification = (u64, [u8; 32]);

/// A stored document's bytes, matched from the start against the pieces of
/// its canonical form.
struct Envelope<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Envelope<'_> {
    /// The next bytes are `piece`: a piece cut from these very bytes at
    /// this position is them without comparing.
    fn expect(&mut self, piece: &[u8]) -> Result<(), UnrecognisedDocument> {
        let rest = &self.bytes[self.at..];
        if !(std::ptr::eq(rest.as_ptr(), piece.as_ptr()) && piece.len() <= rest.len()
            || rest.starts_with(piece))
        {
            return Err(UnrecognisedDocument);
        }
        self.at += piece.len();
        Ok(())
    }
}

/// Returns the canonical body without its final brace, the bytes covered by
/// the device authenticator together with the verified depth.
pub(super) fn decode_stored_document(
    bytes: &[u8],
) -> Result<(DecodedDocument, &[u8], Option<DocumentVerification>), UnrecognisedDocument> {
    decode_stored_document_with(bytes, true)
}

/// [`decode_stored_document`]; with `fast` false, as it was before the
/// lineage had a fast path, for tests to compare.
fn decode_stored_document_with(
    bytes: &[u8],
    fast: bool,
) -> Result<(DecodedDocument, &[u8], Option<DocumentVerification>), UnrecognisedDocument> {
    // The records are checked one by one below: here only their extent. A
    // lineage that is a canonical record is read once, here.
    let mut read_lineage = None;
    let fields = canonical::parse_object_parts(bytes, |name, rest| match name {
        "lineage" if fast => match LineageRecord::read_canonical(rest) {
            Some((record, length)) => {
                read_lineage = Some(record);
                Part::Read(length)
            }
            None => Part::Scan,
        },
        "keys" | "lineage" => Part::Scan,
        _ => Part::Build,
    })
    .map_err(|_| UnrecognisedDocument)?;
    let [
        (format_name, format, _),
        (keys_name, _, keys),
        (lineage_name, _, lineage),
        (revision_name, revision, _),
        rest @ ..,
    ] = fields.as_slice()
    else {
        return Err(UnrecognisedDocument);
    };
    let names = [format_name, keys_name, lineage_name, revision_name];
    let (Some(format), Some(revision)) = (format, revision) else {
        return Err(UnrecognisedDocument);
    };
    if names != ["format", "keys", "lineage", "revision"]
        || format.as_str().ok() != Some(DOCUMENT_FORMAT)
    {
        return Err(UnrecognisedDocument);
    }
    let revision = revision.as_number().map_err(|_| UnrecognisedDocument)?;
    let keys = canonical::parse_array_parts(keys).map_err(|_| UnrecognisedDocument)?;
    // The bytes must be the envelope as the store writes it, around the
    // records as stored: checked in place, piece by piece.
    let mut envelope = Envelope { bytes, at: 0 };
    let encoded = |value: Value| value.encode().map_err(|_| UnrecognisedDocument);
    envelope.expect(b"{\"format\":")?;
    envelope.expect(&encoded(Value::string(DOCUMENT_FORMAT))?)?;
    envelope.expect(b",\"keys\":[")?;
    for (index, key) in keys.iter().enumerate() {
        if index > 0 {
            envelope.expect(b",")?;
        }
        envelope.expect(key)?;
    }
    envelope.expect(b"],\"lineage\":")?;
    envelope.expect(lineage)?;
    envelope.expect(b",\"revision\":")?;
    envelope.expect(&encoded(Value::Number(revision))?)?;
    let body_len = envelope.at;
    let verification = match rest {
        [] => None,
        [(name, Some(value), raw)] if name == "verification" => {
            envelope.expect(b",\"verification\":")?;
            envelope.expect(raw)?;
            (value.encode().ok().as_deref() == Some(*raw))
                .then_some(value)
                .and_then(|value| {
                    let [depth, tag] = value.as_array().ok()? else {
                        return None;
                    };
                    Some((
                        depth.as_number().ok()?,
                        tag.as_bytes().ok()?.try_into().ok()?,
                    ))
                })
        }
        _ => return Err(UnrecognisedDocument),
    };
    envelope.expect(b"}")?;
    if envelope.at != bytes.len() {
        return Err(UnrecognisedDocument);
    }
    Ok((
        DecodedDocument {
            revision,
            lineage: match read_lineage {
                Some(record) => Some(record),
                None if fast => LineageRecord::decode(lineage).ok(),
                None => parse_canonical(lineage)
                    .and_then(|value| LineageRecord::from_value(&value))
                    .ok(),
            },
            keys: keys
                .iter()
                .map(|key| HeldKeyRecord::decode(key).ok())
                .collect(),
        },
        &bytes[..body_len],
        verification,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    const EPOCHS: [&str; 3] = [
        "e0000000-0000-4000-8000-000000000000",
        "e1000000-0000-4000-8000-000000000000",
        "e2000000-0000-4000-8000-000000000000",
    ];

    fn successor(index: usize, bytes: Vec<u8>) -> SpaceSuccessor {
        SpaceSuccessor {
            id: format!("2000000{index}-0000-4000-8000-000000000000"),
            scope_id: "5c0e1d2a-3b4c-7d5e-8f60-718293a4b5c6".into(),
            identifier: "018f2e3d-4c5b-7a69-8877-665544332211".into(),
            predecessor: EPOCHS[index - 1].into(),
            history_epoch_id: EPOCHS[index - 1].into(),
            epoch_id: EPOCHS[index].into(),
            author_account_id: "a11ce000-0000-5000-8000-00000000a11c".into(),
            author_device_id: "d0000000-0000-4000-8000-000000000000".into(),
            author_epoch_id: "a0000000-0000-4000-8000-000000000000".into(),
            verification: bytes.clone(),
            history: vec![],
            account_envelope: vec![0, 9, 10, 99, 100, 255],
            signature: bytes,
        }
    }

    /// A lineage whose strings need escaping and whose bytes take every
    /// value, so both encoders meet every case they handle differently.
    fn lineage() -> LineageRecord {
        let every_byte: Vec<u8> = (0..=255).collect();
        LineageRecord {
            binding: Binding {
                application: "app \"quoted\" \\ \n\u{1f} é \u{1F600}".into(),
                device: "d0000000-0000-4000-8000-000000000000".into(),
                keys: "ab".repeat(32),
            },
            root: SpaceRoot {
                id: "10000000-0000-4000-8000-000000000001".into(),
                scope_id: "5c0e1d2a-3b4c-7d5e-8f60-718293a4b5c6".into(),
                identifier: "018f2e3d-4c5b-7a69-8877-665544332211".into(),
                creator_account_id: "a11ce000-0000-5000-8000-00000000a11c".into(),
                device_id: "d0000000-0000-4000-8000-000000000000".into(),
                account_epoch_id: "a0000000-0000-4000-8000-000000000000".into(),
                epoch_id: EPOCHS[0].into(),
                mechanism: "jazz.wrap.xchacha20poly1305".into(),
                version: u32::MAX,
                verification: vec![1, 2],
                account_envelope: vec![3],
                signature: every_byte.clone(),
            },
            successors: vec![successor(1, every_byte), successor(2, vec![7])],
            signature: vec![4, 255],
        }
    }

    /// The generic decoder alone, as `decode` was before its fast path.
    fn generic(bytes: &[u8]) -> ProtocolResult<LineageRecord> {
        LineageRecord::from_value(&parse_canonical(bytes)?)
    }

    #[test]
    fn the_borrowed_encoding_is_the_value_encoding() {
        let record = lineage();
        for signature in [false, true] {
            assert_eq!(
                record.borrowed(signature).encode().unwrap(),
                record.value(signature).encode().unwrap()
            );
        }
        assert_eq!(
            record.signed_bytes().unwrap(),
            canonical::framed(LINEAGE_FORMAT, record.value(false)).unwrap()
        );
        for row in &record.successors {
            assert_eq!(
                row.borrowed().encode().unwrap(),
                successor_value(row).encode().unwrap()
            );
        }
        assert_eq!(
            record.root.borrowed().encode().unwrap(),
            root_value(&record.root).encode().unwrap()
        );
    }

    #[test]
    fn prefix_hashes_are_the_hashes_of_the_value_encoding() {
        let record = lineage();
        for depth in 0..=record.successors.len() {
            let bytes = canonical::framed(
                PREFIX_FORMAT,
                Value::Array(vec![
                    root_value(&record.root),
                    Value::Array(
                        record.successors[..depth]
                            .iter()
                            .map(successor_value)
                            .collect(),
                    ),
                ]),
            )
            .unwrap();
            let expected = hex(&sha256(&bytes));
            assert_eq!(
                prefix_hash(&record.root, &record.successors[..depth]).unwrap(),
                expected
            );
            assert_eq!(
                prefix_hashes(&record.root, &record.successors, [depth].into_iter()).unwrap(),
                [expected]
            );
        }
    }

    /// Every input the fast path accepts, the generic decoder accepts as
    /// the same record; and it accepts every canonical record. Checked on
    /// the canonical encoding and on every deletion, duplication and
    /// space at each position, and on reordered, repeated and extra
    /// fields.
    #[test]
    fn the_fast_decoder_accepts_exactly_what_the_generic_decoder_accepts() {
        let record = lineage();
        let bytes = record.encode().unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        let mut inputs = vec![bytes.clone()];
        for at in 0..bytes.len() {
            let mut deleted = bytes.clone();
            deleted.remove(at);
            let mut duplicated = bytes.clone();
            duplicated.insert(at, bytes[at]);
            let mut spaced = bytes.clone();
            spaced.insert(at, b' ');
            inputs.extend([deleted, duplicated, spaced]);
            if bytes[at].is_ascii_digit() {
                let mut digit = bytes.clone();
                digit[at] = if digit[at] == b'0' { b'9' } else { b'0' };
                inputs.push(digit);
            }
        }
        for variant in [
            text.replacen(r#""signature":[4,255],"#, "", 1).replacen(
                r#""root":"#,
                r#""signature":[4,255],"root":"#,
                1,
            ),
            text.replacen(
                r#""signature":[4,255]"#,
                r#""signature":[4,255],"signature":[4]"#,
                1,
            ),
            text.replacen(
                r#""signature":[4,255]"#,
                r#""signature":[4,255],"extra":[1]"#,
                1,
            ),
            text.replacen(r#""signature":[4,255]"#, r#""signature":[4,256]"#, 1),
            text.replacen(r#""signature":[4,255]"#, r#""signature":[4,0255]"#, 1),
            text.replacen(r#""signature":[4,255]"#, r#""signature":"04ff""#, 1),
            text.replacen(r#""version":4294967295"#, r#""version":4294967296"#, 1),
            text.replacen("jazz-e2ee-held-lineage-v1", "jazz-e2ee-held-lineage-v2", 1),
            text.replacen(r#""keys":"#, r#""keys":"ab","keys":"#, 1),
            text.replacen(r#"\n"#, r#"\u000a"#, 1),
            text.replacen(r#"é"#, r#"\u00e9"#, 1),
            text.replacen(r#""history":[],"#, "", 1),
        ] {
            assert_ne!(variant, text);
            inputs.push(variant.into_bytes());
        }
        let mut accepted = 0;
        for input in &inputs {
            let fast = LineageRecord::read_canonical(input)
                .filter(|(_, length)| *length == input.len())
                .map(|(record, _)| record);
            let generic = generic(input);
            match (&fast, &generic) {
                (Some(fast), Ok(generic)) => {
                    assert_eq!(fast, generic);
                    accepted += 1;
                }
                (None, Err(_)) => {}
                _ => panic!(
                    "fast {fast:?} and generic {generic:?} disagree on {}",
                    String::from_utf8_lossy(input)
                ),
            }
            assert_eq!(
                LineageRecord::decode(input).map_err(|error| error.to_string()),
                generic.map_err(|error| error.to_string()),
            );
        }
        // The record itself, and the mutations that only change a string's
        // or a byte's value (still canonical, another record), decode;
        // every refused variant was refused by both.
        assert!(accepted > 1 && accepted < inputs.len() / 2, "{accepted}");
    }

    /// The document decoder with the lineage's fast path decodes exactly
    /// what it decoded before, on a stored document and on every deletion,
    /// duplication and inserted space.
    #[test]
    fn a_document_decodes_as_before_the_fast_lineage() {
        let lineage = lineage();
        let key = HeldKeyRecord {
            binding: lineage.binding.clone(),
            root_id: lineage.root.id.clone(),
            epoch_id: EPOCHS[2].into(),
            depth: 2,
            prefix: "cd".repeat(32),
            unpublished: None,
            refused: false,
            envelope: vec![5, 200],
            signature: vec![6],
        };
        let body = HeldDocument {
            revision: 3,
            lineage,
            keys: vec![key],
        }
        .encode()
        .unwrap();
        let bytes = encode_verified_document(&body[..body.len() - 1], 2, &[7; 32]).unwrap();
        let text = String::from_utf8(bytes.clone()).unwrap();
        let mut inputs = vec![bytes.clone(), body];
        for at in 0..bytes.len() {
            let mut deleted = bytes.clone();
            deleted.remove(at);
            let mut duplicated = bytes.clone();
            duplicated.insert(at, bytes[at]);
            let mut spaced = bytes.clone();
            spaced.insert(at, b' ');
            inputs.extend([deleted, duplicated, spaced]);
        }
        inputs.push(
            text.replacen(r#""lineage":"#, r#""lineage": "#, 1)
                .into_bytes(),
        );
        inputs.push(
            text.replacen(r#""lineage":{"#, r#""lineage":{ "#, 1)
                .into_bytes(),
        );
        inputs.push(
            text.replacen(r#","revision":3"#, r#","revision":3,"lineage":{}"#, 1)
                .into_bytes(),
        );
        let mut decoded = 0;
        for input in &inputs {
            let fast = decode_stored_document_with(input, true);
            assert_eq!(
                fast,
                decode_stored_document_with(input, false),
                "{}",
                String::from_utf8_lossy(input)
            );
            decoded += usize::from(fast.is_ok_and(|(document, _, _)| document.lineage.is_some()));
        }
        assert!(decoded > 1, "{decoded}");
    }

    /// A document encodes as it did through [`Value`], with key records of
    /// every mark.
    #[test]
    fn a_document_encodes_as_its_value() {
        let lineage = lineage();
        let key = |depth: u64, unpublished: Option<&str>, refused: bool| HeldKeyRecord {
            binding: lineage.binding.clone(),
            root_id: lineage.root.id.clone(),
            epoch_id: EPOCHS[depth.min(2) as usize].into(),
            depth,
            prefix: "cd".repeat(32),
            unpublished: unpublished.map(str::to_owned),
            refused,
            envelope: (0..=255).collect(),
            signature: vec![6],
        };
        let document = HeldDocument {
            revision: MAX_SAFE_INTEGER,
            keys: vec![
                key(0, None, false),
                key(1, Some("tx \"1\""), false),
                key(2, None, true),
                key(u64::MAX, None, false),
            ],
            lineage: lineage.clone(),
        };
        let value = Value::object(vec![
            ("format", Some(Value::string(DOCUMENT_FORMAT))),
            ("revision", Some(Value::Number(document.revision))),
            ("lineage", Some(document.lineage.value(true))),
            (
                "keys",
                Some(Value::Array(
                    document
                        .keys
                        .iter()
                        .map(|key| key.value(true, true))
                        .collect(),
                )),
            ),
        ]);
        assert_eq!(document.encode().unwrap(), value.encode().unwrap());
        for key in &document.keys {
            for (envelope, signature) in [(false, false), (true, false), (true, true)] {
                assert_eq!(
                    key.borrowed(envelope, signature).encode().unwrap(),
                    key.value(envelope, signature).encode().unwrap()
                );
            }
        }
    }
}
