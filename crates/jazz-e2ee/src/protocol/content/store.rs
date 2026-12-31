//! Held-key documents of the private store (`E2EE_PROTOCOL.md` §6.1,
//! §6.2): sealing a held space into its document, and the checks a
//! document passes on load.
//!
//! A key is sealed to the device: `envelope = seal(device.pub, B(format,
//! body), K)`, then `signature = sign(device.signingKey, B(format, body +
//! envelope))`; the lineage record is signed over `B(format, record without
//! signature)`. Fresh output is opened or verified again, and a failure to
//! read it back is a provider failure.
//!
//! On load, a record that fails a check is skipped and reported, never
//! fatal (§4.2); a lineage record that fails skips the whole document, and
//! the space is acquired again. A provider failure fails the load. A
//! `refused` key is kept for good (§3.2, §6.4): a rewrite of the document
//! keeps every held key and carries over unchanged every key record the
//! load skipped as unsupported (one only a newer client can open may be
//! such a key), and a later record of the same epoch never lifts a
//! refusal. A rewrite drops a record that failed any other check.
//!
//! A document leaves out the record of a key that the load derives again
//! from the records it keeps: walking down from the deepest key, each
//! version's `history` link opens the key it names, which must pass its
//! version's marker. A key is left out only when that walk reproduces it
//! exactly and its mark is `published`, so a version no link reaches (one
//! skipped by a recovery rotation), the keys below a link that does not
//! open, and unpublished or refused keys keep their records. On load, a
//! stored record wins over a derived key, and a link that does not open, or
//! is of a mechanism this reader does not route, ends that walk only: it is
//! never a rejection. A runtime that does not derive loads the records that
//! are present and regains the rest at its next acquisition.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::agility::PublicKey;
use crate::error::Error;
use crate::mechanisms::signature;
use crate::primitives::{hash, sign};
use crate::random::RandomSource;
use crate::registry::Registry;

use super::super::account::build::LocalDevice;
use super::super::domain::{AccountDomain, AppDomain};
use super::super::error::{ProtocolError, ProtocolResult};
use super::super::space::keys::{Outcome, marker};
use super::super::{key_crypto, signing};
use super::held::{HeldEntry, HeldSpace, KeyMark};
pub use super::stored::{
    Binding, DecodedDocument, HeldDocument, HeldKeyRecord, LineageRecord, UnrecognisedDocument,
    decode_document, device_hash, prefix_hash,
};
use super::stored::{
    EncodedLineage, decode_stored_document, document_value, encode_verified_document, prefix_hashes,
};

/// Why a stored record was skipped on load (§6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Rejection {
    /// The binding is not this device's: another application domain,
    /// account, device or device keys.
    Binding,
    /// The device's signature does not verify.
    Signature,
    /// The record does not decode, or does not satisfy its own format: a
    /// root or successor row that does not validate, both marks, or an
    /// empty transaction.
    Malformed,
    /// `successors` is not a chain from the root's epoch.
    NotAChain,
    /// `rootId` is not the lineage's root.
    RootMismatch,
    /// `depth` exceeds the lineage.
    Depth,
    /// `prefix` is not the hash of the lineage prefix of that depth.
    Prefix,
    /// `epochId` is not the epoch at that depth.
    Epoch,
    /// The envelope does not open for this device.
    Envelope,
    /// The opened key fails the marker of its epoch.
    Marker,
    /// A signature, envelope or marker of a mechanism this reader does not
    /// route: unsupported, never invalid.
    Unsupported,
}

/// Which record of a document was skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectedRecord {
    /// The lineage record: the whole document is skipped.
    Lineage,
    /// The held-key record at this position in the document, with its
    /// epoch when it decoded.
    Key {
        index: usize,
        epoch_id: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejected {
    pub record: RejectedRecord,
    pub reason: Rejection,
}

/// The key records of one root's document as this device last sealed or
/// loaded them, each with the key and mark it holds, so a rewrite seals
/// again only the keys that changed ([`StoreOwner::seal_stored_document_reusing`]).
#[derive(Clone, Default)]
pub struct SealedKeys {
    records: BTreeMap<usize, (HeldEntry, HeldKeyRecord)>,
}

impl core::fmt::Debug for SealedKeys {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SealedKeys")
            .field("depths", &self.records.keys().collect::<Vec<_>>())
            .finish()
    }
}

/// The checked lineage and keys of a loaded document, and its skipped records.
#[derive(Debug)]
pub struct Loaded {
    pub revision: u64,
    /// The checked lineage, even when no key loads. A rewrite uses it to
    /// preserve the depths of carried records. Only a space with keys is
    /// held for reads.
    pub space: Option<HeldSpace>,
    pub rejected: Vec<Rejected>,
    /// The key records skipped as [`Rejection::Unsupported`], as stored:
    /// the next rewrite of this document carries them over unchanged
    /// ([`StoreOwner::seal_document`]). Empty when the lineage was skipped.
    pub unsupported: Vec<HeldKeyRecord>,
    /// The same document with an advanced verification depth, if any.
    /// The store must save it only against the revision that was loaded.
    pub updated_document: Option<Vec<u8>>,
    /// The accepted key records, for the next rewrite to reuse.
    pub sealed: SealedKeys,
}

/// The device whose store this is: its application, account and keys.
#[derive(Clone, Copy)]
pub struct StoreOwner<'a> {
    pub registry: &'a Registry,
    pub domain: &'a AppDomain,
    /// The device's account: the store's scope is `Dₐ(account)`.
    pub account_id: &'a str,
    pub device: &'a LocalDevice,
}

/// A check's outcome that is not a provider failure.
pub(super) type Checked<T> = Result<T, Rejection>;

impl StoreOwner<'_> {
    fn scope(&self) -> ProtocolResult<AccountDomain> {
        self.domain.account(self.account_id)
    }

    /// This device's binding: `{ application: Dₐ(self), device: deviceId,
    /// keys: <device hash> }`.
    pub fn binding(&self) -> ProtocolResult<Binding> {
        #[cfg(test)]
        BINDINGS_DERIVED.set(BINDINGS_DERIVED.get() + 1);
        Ok(Binding {
            application: self.scope()?.as_str().to_owned(),
            device: self.device.id.clone(),
            keys: device_hash(&self.device.sealing.public, &self.device.signing.public)?,
        })
    }

    /// Signs with the device's signing key and verifies the signature
    /// again; a failure to read it back is a provider failure.
    pub(super) fn sign(&self, bytes: &[u8]) -> ProtocolResult<Vec<u8>> {
        key_crypto::sign(self.registry, &self.device.signing, bytes)
    }

    pub(super) fn verify(&self, bytes: &[u8], signature: &[u8]) -> ProtocolResult<Checked<()>> {
        verify_stored_signature(self.registry, &self.device.signing.public, bytes, signature)
    }

    /// The lineage record of `space`, signed by the device.
    pub fn seal_lineage(&self, space: &HeldSpace) -> ProtocolResult<LineageRecord> {
        let mut record = LineageRecord {
            binding: self.binding()?,
            root: space.root.clone(),
            successors: space.successors.clone(),
            signature: Vec::new(),
        };
        record.signature = self.sign(&record.signed_bytes()?)?;
        Ok(record)
    }

    /// The held-key record of the key at `depth` of `space`, sealed with
    /// the device's own sealing mechanism and opened again, then signed.
    pub fn seal_key(
        &self,
        space: &HeldSpace,
        depth: usize,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<HeldKeyRecord> {
        let entry = space
            .keys
            .get(&depth)
            .ok_or(ProtocolError::InvalidRecord("no key held at that depth"))?;
        let prefix = prefix_hash(&space.root, &space.successors[..depth])?;
        self.seal_key_with_prefix(space, depth, entry, prefix, self.binding()?, rng)
    }

    fn seal_key_with_prefix(
        &self,
        space: &HeldSpace,
        depth: usize,
        entry: &HeldEntry,
        prefix: String,
        binding: Binding,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<HeldKeyRecord> {
        let (unpublished, refused) = match &entry.mark {
            KeyMark::Published => (None, false),
            KeyMark::Unpublished { transaction } => (Some(transaction.clone()), false),
            KeyMark::Refused => (None, true),
        };
        let mut record = HeldKeyRecord {
            binding,
            root_id: space.root.id.clone(),
            epoch_id: space
                .epoch_at(depth)
                .expect("a held depth is in the lineage")
                .to_owned(),
            depth: depth as u64,
            prefix,
            unpublished,
            refused,
            envelope: Vec::new(),
            signature: Vec::new(),
        };
        #[cfg(test)]
        KEY_RECORDS_SEALED.set(KEY_RECORDS_SEALED.get() + 1);
        let body = record.body_bytes()?;
        let sealing = &self.device.sealing;
        let sealer = self
            .registry
            .key_sealer(sealing.public.mechanism.as_mechanism())?;
        let envelope = sealer.seal(&sealing.public, &body, &entry.key, rng)?;
        key_crypto::check_sealed(
            self.registry,
            core::slice::from_ref(sealing),
            &body,
            &envelope,
            &entry.key,
        )?;
        record.envelope = envelope;
        record.signature = self.sign(&record.signed_bytes()?)?;
        Ok(record)
    }

    /// The whole document of `space`: its lineage, the records of
    /// `carried`, unchanged, and one record per held key that the load
    /// does not derive again from the others (see the module
    /// documentation). Storing a key rewrites only its root's document
    /// (§6.1). `carried` are the records
    /// the last load of this document skipped as unsupported
    /// ([`Loaded::unsupported`]), so that a key this device cannot open is
    /// not lost; it is empty only for a new document: passing `&[]` when
    /// rewriting an existing document drops them. A carried record of
    /// another root, or one deeper than `space`'s lineage reaches, is an
    /// invalid input: extend the lineage first, or the next load would
    /// drop the record.
    pub fn seal_document(
        &self,
        space: &HeldSpace,
        carried: &[HeldKeyRecord],
        revision: u64,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<HeldDocument> {
        self.seal_document_reusing(space, carried, revision, &SealedKeys::default(), rng)
            .map(|(document, _)| document)
    }

    /// [`Self::seal_document`], reusing each record of `previous` whose key,
    /// mark, binding, epoch and prefix are unchanged instead of sealing and
    /// signing it again; returns the records for the next rewrite.
    fn seal_document_reusing(
        &self,
        space: &HeldSpace,
        carried: &[HeldKeyRecord],
        revision: u64,
        previous: &SealedKeys,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<(HeldDocument, SealedKeys)> {
        let rows = EncodedLineage::new(&space.root, &space.successors)?;
        let (binding, signature, keys, sealed) =
            self.seal_records(space, carried, previous, &rows, rng)?;
        let lineage = LineageRecord {
            binding,
            root: space.root.clone(),
            successors: space.successors.clone(),
            signature,
        };
        Ok((
            HeldDocument {
                revision,
                lineage,
                keys,
            },
            sealed,
        ))
    }

    /// What a document of `space` holds besides its rows: the binding, the
    /// lineage signature over `rows`, and its key records (see
    /// [`Self::seal_document`]), with the records for the next rewrite.
    fn seal_records(
        &self,
        space: &HeldSpace,
        carried: &[HeldKeyRecord],
        previous: &SealedKeys,
        rows: &EncodedLineage,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<(Binding, Vec<u8>, Vec<HeldKeyRecord>, SealedKeys)> {
        if carried.iter().any(|record| record.root_id != space.root.id) {
            return Err(ProtocolError::InvalidRecord(
                "a carried record of another root",
            ));
        }
        // A carried record must stay loadable: the lineage written now has
        // to reach its depth, or the next load would drop it (§6.2).
        let reach = space.successors.len() as u64;
        if carried.iter().any(|record| record.depth > reach) {
            return Err(ProtocolError::InvalidRecord(
                "a carried record deeper than the lineage",
            ));
        }
        // As `seal_lineage`, from the rows already encoded.
        let binding = self.binding()?;
        let signature = self.sign(&rows.signed_bytes(&binding)?)?;
        let left_out = self.derived_on_load(space, carried)?;
        let stored = || {
            space
                .keys
                .iter()
                .filter(|(depth, _)| !left_out.contains(depth))
        };
        let prefixes = rows.prefix_hashes(
            stored()
                .map(|(&depth, _)| depth)
                .collect::<Vec<_>>()
                .into_iter(),
        )?;
        // Carried records first: a reader that opens both lets this
        // device's own record of an epoch replace one carried, unless the
        // carried one is `refused`.
        let mut keys = Vec::with_capacity(carried.len() + space.keys.len() - left_out.len());
        keys.extend_from_slice(carried);
        let mut sealed = SealedKeys::default();
        for ((&depth, entry), prefix) in stored().zip(prefixes) {
            let reused = previous.records.get(&depth).filter(|(held, record)| {
                held.mark == entry.mark
                    && bool::from(held.key.ct_eq(&*entry.key))
                    && record.binding == binding
                    && record.root_id == space.root.id
                    && record.depth == depth as u64
                    && space.epoch_at(depth) == Some(record.epoch_id.as_str())
                    && record.prefix == prefix
            });
            let record = match reused {
                Some((_, record)) => record.clone(),
                None => {
                    self.seal_key_with_prefix(space, depth, entry, prefix, binding.clone(), rng)?
                }
            };
            sealed
                .records
                .insert(depth, (entry.clone(), record.clone()));
            keys.push(record);
        }
        Ok((binding, signature, keys, sealed))
    }

    /// The held depths whose records a document of `space` leaves out: the
    /// load ([`Self::derive_held_keys`]) derives each of them again, as the
    /// same key and as `published`, from the records kept. This runs the
    /// load's walk, deepest first: at each depth the load holds the stored
    /// key if this owner's load holds its record, else the key derived
    /// from above, and the walk continues from it. A depth with a carried
    /// record keeps its own.
    fn derived_on_load(
        &self,
        space: &HeldSpace,
        carried: &[HeldKeyRecord],
    ) -> ProtocolResult<BTreeSet<usize>> {
        let mut left_out = BTreeSet::new();
        if !derives_held_keys() {
            return Ok(left_out);
        }
        let Some(&deepest) = space.keys.keys().next_back() else {
            return Ok(left_out);
        };
        let carried: BTreeSet<u64> = carried.iter().map(|record| record.depth).collect();
        // What the load holds at each depth once the walk reaches it.
        let mut loaded: BTreeMap<usize, Zeroizing<[u8; 32]>> = BTreeMap::new();
        let mut depths = EpochDepths::default();
        for depth in (0..=deepest).rev() {
            if let Some(entry) = space.keys.get(&depth) {
                let reproduced = loaded
                    .get(&depth)
                    .is_some_and(|derived| bool::from(derived.ct_eq(&*entry.key)));
                if reproduced
                    && entry.mark == KeyMark::Published
                    && !carried.contains(&(depth as u64))
                {
                    left_out.insert(depth);
                } else if self.record_loads(space, depth, &entry.key)? {
                    loaded.insert(depth, entry.key.clone());
                }
            }
            let Some(key) = loaded.get(&depth) else {
                continue;
            };
            if let Some((target, derived)) =
                derive_below(self.registry, space, &mut depths, depth, key)?
                && !loaded.contains_key(&target)
            {
                loaded.insert(target, derived);
            }
        }
        Ok(left_out)
    }

    /// Whether this owner's load holds the record it seals of `key` at
    /// `depth`: the record opens with the device's own sealing key, so the
    /// load holds it exactly when the key passes its version's marker under
    /// this owner's mechanisms. A record whose marker this owner does not
    /// route is kept but not held, so the walk does not continue from it.
    fn record_loads(
        &self,
        space: &HeldSpace,
        depth: usize,
        key: &[u8; 32],
    ) -> ProtocolResult<bool> {
        let version = depth.checked_sub(1).map(|at| &space.successors[at]);
        Ok(matches!(
            marker(
                self.registry,
                key,
                &space.application,
                &space.scope,
                &space.root,
                version,
            )?,
            Outcome::Ok(())
        ))
    }

    /// Derives, deepest first, the key each held key's `history` link
    /// opens, and holds it as `published` where no key is held yet (§3.3):
    /// a stored record wins over a derived key. A link that does not open,
    /// or is of a mechanism this reader does not route, ends that walk
    /// only. A depth with a `carried` record (one skipped as unsupported)
    /// never holds a derived key: that record may mark the key refused,
    /// which this reader cannot see. The walk still continues below it
    /// with the derived key, as the save's walk ([`Self::derived_on_load`])
    /// does, so the keys a document left out below it load again.
    fn derive_held_keys(
        &self,
        space: &mut HeldSpace,
        carried: &[HeldKeyRecord],
    ) -> ProtocolResult<()> {
        if !derives_held_keys() {
            return Ok(());
        }
        let carried: BTreeSet<u64> = carried.iter().map(|record| record.depth).collect();
        // Keys derived at carried depths: walked from, never held.
        let mut walked: BTreeMap<usize, Zeroizing<[u8; 32]>> = BTreeMap::new();
        let mut depths = EpochDepths::default();
        for depth in (1..=space.successors.len()).rev() {
            let Some(key) = space
                .keys
                .get(&depth)
                .map(|entry| &entry.key)
                .or_else(|| walked.get(&depth))
            else {
                continue;
            };
            let Some((target, key)) = derive_below(self.registry, space, &mut depths, depth, key)?
            else {
                continue;
            };
            if space.keys.contains_key(&target) || walked.contains_key(&target) {
                continue;
            }
            if carried.contains(&(target as u64)) {
                walked.insert(target, key);
            } else {
                space.keep_entry(
                    target,
                    HeldEntry {
                        key,
                        mark: KeyMark::Published,
                    },
                );
            }
        }
        Ok(())
    }

    /// Encodes the held space for the private store, authenticating the
    /// records, removal counter and previously checked depth together.
    pub fn seal_stored_document(
        &self,
        space: &HeldSpace,
        carried: &[HeldKeyRecord],
        revision: u64,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<Vec<u8>> {
        self.seal_stored_document_reusing(space, carried, revision, &SealedKeys::default(), rng)
            .map(|(bytes, _)| bytes)
    }

    /// [`Self::seal_stored_document`], sealing again only the keys whose
    /// records in `previous` (from the last load or save of this document)
    /// no longer match; returns the records for the next rewrite.
    pub fn seal_stored_document_reusing(
        &self,
        space: &HeldSpace,
        carried: &[HeldKeyRecord],
        revision: u64,
        previous: &SealedKeys,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<(Vec<u8>, SealedKeys)> {
        let rows = EncodedLineage::new(&space.root, &space.successors)?;
        let (binding, signature, keys, sealed) =
            self.seal_records(space, carried, previous, &rows, rng)?;
        // The bytes `seal_document_reusing(..).encode()` gives, without
        // copying the lineage.
        let bytes =
            document_value(revision, rows.record(&binding, Some(&signature)), &keys)?.encode()?;
        let verified = space
            .verified_through
            .filter(|&verified| carried.iter().all(|record| record.depth > verified as u64));
        let bytes = match (verified, self.document_key()) {
            (Some(depth), Some(key)) => {
                Self::authenticate_document(&bytes[..bytes.len() - 1], depth, &key)?
            }
            _ => bytes,
        };
        Ok((bytes, sealed))
    }

    fn document_key(&self) -> Option<Zeroizing<[u8; 32]>> {
        // Record authentication already depends on the signing key.
        // The built-in signer stores its seed; custom signers may hold
        // an opaque handle instead of key material.
        let signing = &self.device.signing;
        if signing.public.mechanism != signature::MECHANISM {
            return None;
        }
        let secret: &[u8; sign::SECRET_KEY_BYTES] = signing.secret.as_bytes().try_into().ok()?;
        let seed = secret.first_chunk::<{ sign::SEED_BYTES }>()?;
        Some(hash::keyed_hash(
            seed,
            b"jazz.e2ee.held-document-authentication.v1\0",
        ))
    }

    fn authenticate_document(body: &[u8], depth: usize, key: &[u8; 32]) -> ProtocolResult<Vec<u8>> {
        let depth = depth as u64;
        let tag = hash::keyed_hash_parts(key, &[&depth.to_be_bytes(), body]);
        encode_verified_document(body, depth, &tag)
    }

    /// Removes the verification hint without changing any of the records.
    pub fn clear_document_verification(bytes: &[u8]) -> Option<Vec<u8>> {
        let (_, body, _) = decode_stored_document(bytes).ok()?;
        if body.len() + 1 == bytes.len() {
            return None;
        }
        let mut cleared = body.to_vec();
        cleared.push(b'}');
        Some(cleared)
    }

    /// The lineage checks of §6.2: binding, signature, the root decodes and
    /// is a root of its address, and `successors` is a chain from the
    /// root's epoch with no epoch repeated.
    ///
    /// `authenticated`: the document's authenticator verified, so this
    /// device stored this lineage after its signature verified (on a load
    /// that rejected nothing, or when it signed it). The authenticator's key
    /// is derived from the same signing seed, and a signature's validity
    /// under a key does not change, so the signature is not verified again;
    /// a signing mechanism this registry no longer routes is still
    /// unsupported.
    fn check_lineage(
        &self,
        record: &LineageRecord,
        binding: &Binding,
        authenticated: bool,
    ) -> ProtocolResult<Checked<()>> {
        if &record.binding != binding {
            return Ok(Err(Rejection::Binding));
        }
        if authenticated {
            #[cfg(test)]
            LINEAGE_SIGNATURES_TRUSTED.set(LINEAGE_SIGNATURES_TRUSTED.get() + 1);
            if self
                .registry
                .signer(self.device.signing.public.mechanism.as_mechanism())
                .is_err()
            {
                return Ok(Err(Rejection::Unsupported));
            }
        } else if let Err(reason) = self.verify(&record.signed_bytes()?, &record.signature)? {
            return Ok(Err(reason));
        }
        let Ok(scope) = record.root.validate().and_then(|()| record.root.scope()) else {
            return Ok(Err(Rejection::Malformed));
        };
        let mut previous = record.root.epoch_id.as_str();
        let mut used = BTreeSet::from([previous]);
        for successor in &record.successors {
            if successor.validate(&scope).is_err() {
                return Ok(Err(Rejection::Malformed));
            }
            if successor.predecessor != previous || !used.insert(successor.epoch_id.as_str()) {
                return Ok(Err(Rejection::NotAChain));
            }
            previous = &successor.epoch_id;
        }
        Ok(Ok(()))
    }

    /// The held-key record checks of §6.2, against an accepted lineage;
    /// returns the depth, the opened key and its mark.
    fn check_key(
        &self,
        space: &HeldSpace,
        prefixes: &[String],
        record: &HeldKeyRecord,
        binding: &Binding,
        verified_through: Option<usize>,
    ) -> ProtocolResult<Checked<(usize, HeldEntry)>> {
        let depth = usize::try_from(record.depth).unwrap_or(usize::MAX);
        let verified = verified_through.is_some_and(|verified| depth <= verified);
        if !verified {
            #[cfg(test)]
            KEY_RECORDS_VERIFIED.set(KEY_RECORDS_VERIFIED.get() + 1);
            if &record.binding != binding {
                return Ok(Err(Rejection::Binding));
            }
            if let Err(reason) = self.verify(&record.signed_bytes()?, &record.signature)? {
                return Ok(Err(reason));
            }
        }
        let mark = match (&record.unpublished, record.refused) {
            (None, false) => KeyMark::Published,
            (Some(transaction), false) if !transaction.is_empty() => KeyMark::Unpublished {
                transaction: transaction.clone(),
            },
            (None, true) => KeyMark::Refused,
            _ => return Ok(Err(Rejection::Malformed)),
        };
        if record.root_id != space.root.id {
            return Ok(Err(Rejection::RootMismatch));
        }
        if depth > space.successors.len() {
            return Ok(Err(Rejection::Depth));
        }
        if !verified && prefixes[depth] != record.prefix {
            return Ok(Err(Rejection::Prefix));
        }
        if space.epoch_at(depth) != Some(record.epoch_id.as_str()) {
            return Ok(Err(Rejection::Epoch));
        }
        #[cfg(test)]
        KEY_ENVELOPES_OPENED.set(KEY_ENVELOPES_OPENED.get() + 1);
        let key = match self.registry.open_sealed(
            &self.device.sealing_pairs(),
            &record.body_bytes()?,
            &record.envelope,
        ) {
            Ok(key) => key,
            Err(Error::UnsupportedFormat) => return Ok(Err(Rejection::Unsupported)),
            Err(Error::CryptoFailure) => return Err(ProtocolError::ProviderFailure),
            Err(_) => return Ok(Err(Rejection::Envelope)),
        };
        let successor = depth.checked_sub(1).map(|at| &space.successors[at]);
        if verified {
            let verification = successor.map_or(&space.root.verification, |row| &row.verification);
            if self.registry.key_wrapper_for(verification).is_err() {
                return Ok(Err(Rejection::Unsupported));
            }
        } else {
            match marker(
                self.registry,
                &key,
                &space.application,
                &space.scope,
                &space.root,
                successor,
            )? {
                Outcome::Ok(()) => {}
                Outcome::Invalid => return Ok(Err(Rejection::Marker)),
                Outcome::Unsupported => return Ok(Err(Rejection::Unsupported)),
            }
        }
        Ok(Ok((
            depth,
            HeldEntry {
                key: Zeroizing::new(*key),
                mark,
            },
        )))
    }

    /// Loads one decoded document with the checks of §6.2. Records that
    /// fail are skipped and reported; a lineage that fails skips the
    /// document. Two records of one epoch: the later replaces the earlier,
    /// except that a `refused` mark is final. A provider failure fails the
    /// load.
    pub fn load(&self, document: &DecodedDocument) -> ProtocolResult<Loaded> {
        self.load_with_verification(document.clone(), None)
    }

    /// Reopens the stored bytes. A missing or invalid authenticator uses
    /// the same per-record checks as an unmarked document.
    pub fn load_stored_document(&self, bytes: &[u8]) -> ProtocolResult<Option<Loaded>> {
        let Ok((document, body, verification)) = decode_stored_document(bytes) else {
            return Ok(None);
        };
        let key = self.document_key();
        let verified = verification
            .zip(key.as_ref())
            .and_then(|((depth, tag), key)| {
                let expected = hash::keyed_hash_parts(key, &[&depth.to_be_bytes(), body]);
                bool::from(expected.ct_eq(&tag)).then_some(usize::try_from(depth).ok()?)
            })
            .filter(|&depth| {
                document
                    .lineage
                    .as_ref()
                    .is_some_and(|lineage| depth <= lineage.successors.len())
            });
        let mut loaded = self.load_with_verification(document, verified)?;
        if let (Some(space), Some(key)) = (&mut loaded.space, key)
            && loaded.rejected.is_empty()
        {
            space.verified_through = space.published_run();
            if let Some(depth) = space
                .verified_through
                .filter(|&depth| Some(depth) > verified)
            {
                loaded.updated_document = Some(Self::authenticate_document(body, depth, &key)?);
            }
        }
        Ok(Some(loaded))
    }

    /// Takes the document, so that its lineage moves into the held space.
    fn load_with_verification(
        &self,
        document: DecodedDocument,
        verified_through: Option<usize>,
    ) -> ProtocolResult<Loaded> {
        let DecodedDocument {
            revision,
            lineage,
            keys,
        } = document;
        let Some(lineage) = lineage else {
            return Ok(Self::skipped(revision, Rejection::Malformed));
        };
        let binding = self.binding()?;
        if let Err(reason) = self.check_lineage(&lineage, &binding, verified_through.is_some())? {
            return Ok(Self::skipped(revision, reason));
        }
        let LineageRecord {
            root, successors, ..
        } = lineage;
        let mut space = HeldSpace {
            application: self.domain.account(&root.creator_account_id)?,
            scope: root.scope()?,
            root,
            successors,
            keys: BTreeMap::new(),
            verified_through: None,
        };
        // Hash the lineage once, then check keys in document order so
        // duplicate and refused records keep their existing precedence.
        let prefix_count = keys
            .iter()
            .flatten()
            .filter_map(|record| usize::try_from(record.depth).ok())
            .filter(|&depth| depth <= space.successors.len())
            .filter(|&depth| verified_through.is_none_or(|verified| depth > verified))
            .max()
            .map_or(0, |depth| depth + 1);
        let prefixes = prefix_hashes(&space.root, &space.successors, 0..prefix_count)?;
        let mut rejected = Vec::new();
        let mut unsupported = Vec::new();
        let mut sealed = SealedKeys::default();
        for (index, record) in keys.iter().enumerate() {
            let outcome = match record {
                Some(record) => {
                    self.check_key(&space, &prefixes, record, &binding, verified_through)?
                }
                None => Err(Rejection::Malformed),
            };
            match outcome {
                Ok((depth, entry)) => {
                    // A record whose entry is not the one kept (a later
                    // duplicate under a refused mark) is never reused: the
                    // rewrite compares the entry it holds.
                    if let Some(record) = record {
                        sealed
                            .records
                            .insert(depth, (entry.clone(), record.clone()));
                    }
                    space.keep_entry(depth, entry);
                }
                Err(reason) => {
                    if let (Rejection::Unsupported, Some(record)) = (reason, record) {
                        unsupported.push(record.clone());
                    }
                    rejected.push(Rejected {
                        record: RejectedRecord::Key {
                            index,
                            epoch_id: record.as_ref().map(|record| record.epoch_id.clone()),
                        },
                        reason,
                    });
                }
            }
        }
        self.derive_held_keys(&mut space, &unsupported)?;
        Ok(Loaded {
            revision,
            space: Some(space),
            rejected,
            unsupported,
            updated_document: None,
            sealed,
        })
    }

    fn skipped(revision: u64, reason: Rejection) -> Loaded {
        Loaded {
            revision,
            space: None,
            rejected: vec![Rejected {
                record: RejectedRecord::Lineage,
                reason,
            }],
            unsupported: Vec::new(),
            updated_document: None,
            sealed: SealedKeys::default(),
        }
    }
}

/// The depth whose key the `history` link of the version at `depth` wraps:
/// its predecessor's, except after a recovery rotation (§3.5). `None` for
/// the root, and for a link that names no earlier version of the lineage.
fn history_target(space: &HeldSpace, depths: &mut EpochDepths, depth: usize) -> Option<usize> {
    let successor = space.successors.get(depth.checked_sub(1)?)?;
    let epoch = successor.history_epoch_id.as_str();
    if space.epoch_at(depth - 1) == Some(epoch) {
        return Some(depth - 1);
    }
    depths
        .depth_of(space, epoch)
        .filter(|&target| target < depth)
}

/// The depth of each epoch of one walk's lineage, indexed on the first
/// link that skips a version, so that a walk over many recovery rotations
/// looks each one up once instead of scanning the lineage. The lineage
/// must not change during the walk. Where an epoch repeats, its shallowest
/// depth, as [`HeldSpace::depth_of`] gives.
#[derive(Default)]
struct EpochDepths(Option<HashMap<String, usize>>);

impl EpochDepths {
    fn depth_of(&mut self, space: &HeldSpace, epoch: &str) -> Option<usize> {
        self.0
            .get_or_insert_with(|| {
                #[cfg(test)]
                EPOCHS_VISITED.set(EPOCHS_VISITED.get() + space.successors.len() + 1);
                (0..=space.successors.len())
                    .rev()
                    .filter_map(|depth| Some((space.epoch_at(depth)?.to_owned(), depth)))
                    .collect()
            })
            .get(epoch)
            .copied()
    }
}

/// Opens the `history` link of the version at `depth` with `key`, that
/// version's key, and checks the opened key against the marker of the
/// version the link names: the step of the walk that saving and loading a
/// document share. `None` when there is no link, or the link or the marker
/// does not open, is of a mechanism this reader does not route, or is of
/// one that holds no key for it. A provider failure fails.
fn derive_below(
    registry: &Registry,
    space: &HeldSpace,
    depths: &mut EpochDepths,
    depth: usize,
    key: &[u8; 32],
) -> ProtocolResult<Option<(usize, Zeroizing<[u8; 32]>)>> {
    let Some(target) = history_target(space, depths, depth) else {
        return Ok(None);
    };
    let successor = &space.successors[depth - 1];
    let context = successor.history_context(&space.application, &space.scope)?;
    // As a space reader does, a mechanism that holds no key for this link
    // ends the walk, like one this reader does not route.
    let opened = match key_crypto::unwrap(registry, key, &context, &successor.history) {
        Ok(Outcome::Ok(opened)) => opened,
        Ok(Outcome::Invalid | Outcome::Unsupported)
        | Err(ProtocolError::Crypto(Error::NoKeyForMechanism)) => return Ok(None),
        Err(error) => return Err(error),
    };
    let version = target.checked_sub(1).map(|at| &space.successors[at]);
    Ok(
        match marker(
            registry,
            &opened,
            &space.application,
            &space.scope,
            &space.root,
            version,
        )? {
            Outcome::Ok(()) => Some((target, opened)),
            Outcome::Invalid | Outcome::Unsupported => None,
        },
    )
}

/// Whether documents leave out the records of keys the load derives, and
/// the load derives them. Tests turn it off to act as a runtime that
/// predates derivation: it writes one record per held key and loads only
/// the records present.
#[cfg(not(any(test, feature = "conformance")))]
fn derives_held_keys() -> bool {
    true
}

#[cfg(any(test, feature = "conformance"))]
fn derives_held_keys() -> bool {
    DERIVES_HELD_KEYS.get()
}

/// For tests only: makes every [`StoreOwner`] on this thread act as a
/// runtime that predates derived held keys (`false`), writing one record
/// per held key and loading only the records present, or as this one
/// (`true`, the default).
#[doc(hidden)]
#[cfg(any(test, feature = "conformance"))]
pub fn set_derives_held_keys(derives: bool) {
    DERIVES_HELD_KEYS.set(derives);
}

#[cfg(any(test, feature = "conformance"))]
std::thread_local! {
    static DERIVES_HELD_KEYS: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
}

pub(super) fn verify_stored_signature(
    registry: &Registry,
    key: &PublicKey,
    bytes: &[u8],
    signature: &[u8],
) -> ProtocolResult<Checked<()>> {
    match signing::verify(registry, key, bytes, signature) {
        Ok(true) => Ok(Ok(())),
        Ok(false) => Ok(Err(Rejection::Signature)),
        Err(ProtocolError::Unsupported(_))
        | Err(ProtocolError::Crypto(Error::UnsupportedFormat)) => Ok(Err(Rejection::Unsupported)),
        Err(ProtocolError::ProviderFailure) => Err(ProtocolError::ProviderFailure),
        Err(_) => Ok(Err(Rejection::Signature)),
    }
}

#[cfg(test)]
std::thread_local! {
    static BINDINGS_DERIVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static KEY_RECORDS_VERIFIED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static LINEAGE_SIGNATURES_TRUSTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static KEY_RECORDS_SEALED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static KEY_ENVELOPES_OPENED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Lineage epochs compared or indexed to find a version's depth.
    pub(super) static EPOCHS_VISITED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::super::stored::PREFIX_ROWS_ENCODED;
    use super::*;
    use crate::agility::MechanismConfig;
    use crate::agility::{KeyWrapper, MechanismImpl};
    use crate::conformance::FixedRandom;
    use crate::envelope::Mechanism;
    use crate::mechanisms::key_envelope;
    use crate::protocol::records::space::{SpaceRoot, SpaceSuccessor};
    use std::sync::Arc;

    const ALICE: &str = "a11ce000-0000-5000-8000-00000000a11c";

    fn test_id(number: usize) -> String {
        format!("00000000-0000-4000-8000-{number:012x}")
    }

    /// Alice's device, with what a [`StoreOwner`] borrows.
    struct Alice {
        domain: AppDomain,
        registry: Registry,
        device: LocalDevice,
    }

    impl Alice {
        fn new(rng: &mut dyn RandomSource) -> Self {
            let domain = AppDomain::new(&test_id(1), Some("dev")).unwrap();
            let registry = Registry::builtin();
            let suite = registry.select(&MechanismConfig::default()).unwrap();
            let application = domain.account(ALICE).unwrap();
            let device = LocalDevice::generate(&suite, &registry, &application, rng).unwrap();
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

        /// Alice's space rotated `rotations` times, holding every key
        /// (the key at depth `d` is `[d; 32]`). No `history` link opens.
        fn space(&self, rotations: usize, rng: &mut dyn RandomSource) -> HeldSpace {
            self.chain(&vec![Link::Broken; rotations], rng)
        }

        /// Alice's space rotated once per entry of `links`, each
        /// successor's `history` written as its entry says, holding every
        /// key (the key at depth `d` is `[d; 32]`).
        fn chain(&self, links: &[Link], rng: &mut dyn RandomSource) -> HeldSpace {
            let suite = self.registry.select(&MechanismConfig::default()).unwrap();
            let mechanism = suite.key_wrap.mechanism();
            let application = self.domain.account(ALICE).unwrap();
            let mut root = SpaceRoot {
                id: test_id(2),
                scope_id: test_id(3),
                identifier: test_id(4),
                creator_account_id: ALICE.into(),
                device_id: self.device.id.clone(),
                account_epoch_id: test_id(5),
                epoch_id: test_id(1000),
                mechanism: mechanism.id.into(),
                version: mechanism.version,
                verification: Vec::new(),
                account_envelope: vec![1],
                signature: vec![1],
            };
            let root_key = [0; 32];
            root.verification = suite
                .key_wrap
                .wrap(
                    &root_key,
                    &root.marker_context(&application).unwrap(),
                    &[0; 32],
                    rng,
                )
                .unwrap();
            let mut space = HeldSpace {
                application,
                scope: root.scope().unwrap(),
                root,
                successors: Vec::new(),
                keys: BTreeMap::from([(
                    0,
                    HeldEntry {
                        key: Zeroizing::new(root_key),
                        mark: KeyMark::Published,
                    },
                )]),
                verified_through: None,
            };
            for (depth, &link) in (1..).zip(links) {
                let predecessor = space.epoch_at(depth - 1).unwrap().to_owned();
                let target = match link {
                    Link::Recovery(target) => target,
                    _ => depth - 1,
                };
                let mut successor = SpaceSuccessor {
                    id: test_id(100 + depth),
                    scope_id: space.root.scope_id.clone(),
                    identifier: space.root.identifier.clone(),
                    predecessor,
                    history_epoch_id: space.epoch_at(target).unwrap().to_owned(),
                    epoch_id: test_id(1000 + depth),
                    author_account_id: ALICE.into(),
                    author_device_id: self.device.id.clone(),
                    author_epoch_id: space.root.account_epoch_id.clone(),
                    verification: Vec::new(),
                    history: vec![1],
                    account_envelope: vec![1],
                    signature: vec![1],
                };
                let key = Zeroizing::new([depth as u8; 32]);
                let context = successor
                    .marker_context(&space.application, &space.scope)
                    .unwrap();
                successor.verification =
                    suite.key_wrap.wrap(&key, &context, &[0; 32], rng).unwrap();
                let context = successor
                    .history_context(&space.application, &space.scope)
                    .unwrap();
                let wrapper: &dyn KeyWrapper = match link {
                    Link::Broken => &Broken,
                    Link::Unrouted => &key_envelope::Sibling(UNROUTED),
                    Link::Predecessor | Link::Recovery(_) => suite.key_wrap,
                };
                successor.history = wrapper
                    .wrap(&key, &context, &[target as u8; 32], rng)
                    .unwrap();
                space.successors.push(successor);
                space.keep_entry(
                    depth,
                    HeldEntry {
                        key,
                        mark: KeyMark::Published,
                    },
                );
            }
            space
        }
    }

    /// How a successor's `history` link is written.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Link {
        /// Wraps the predecessor's key.
        Predecessor,
        /// Wraps the key of this earlier depth: a recovery rotation (§3.5)
        /// that skips the versions between.
        Recovery(usize),
        /// Does not open.
        Broken,
        /// Wraps the predecessor's key under [`UNROUTED`], a mechanism only
        /// [`wide_registry`] routes.
        Unrouted,
    }

    const UNROUTED: Mechanism<'static> = Mechanism::new("com.example.wrap", 1);

    /// The built-in mechanisms and a key wrapper of [`UNROUTED`].
    fn wide_registry() -> Registry {
        let mut registry = Registry::builtin();
        registry
            .register_key_wrapper(Arc::new(key_envelope::Sibling(UNROUTED)))
            .unwrap();
        registry
    }

    /// Writes a `history` link that is not an envelope.
    struct Broken;

    impl MechanismImpl for Broken {
        fn mechanism(&self) -> Mechanism<'static> {
            UNROUTED
        }
    }

    impl KeyWrapper for Broken {
        fn wrap(
            &self,
            _: &[u8; 32],
            _: &[u8],
            _: &[u8; 32],
            _: &mut dyn RandomSource,
        ) -> crate::Result<Vec<u8>> {
            Ok(vec![1])
        }

        fn unwrap(&self, _: &[u8; 32], _: &[u8], _: &[u8]) -> crate::Result<Zeroizing<[u8; 32]>> {
            Err(Error::InvalidCiphertext)
        }
    }

    /// `space` as it was after `rotations` rotations.
    fn truncated(space: &HeldSpace, rotations: usize) -> HeldSpace {
        let mut earlier = space.clone();
        earlier.successors.truncate(rotations);
        earlier.keys.retain(|&depth, _| depth <= rotations);
        earlier
    }

    fn cycling_random() -> FixedRandom {
        FixedRandom((0..=255).cycle().take(65_536).collect())
    }

    /// Alice seals and reopens each held version of her rotated space.
    /// The store's public API does not expose prefix or binding work.
    #[test]
    fn loading_rotations_encodes_each_prefix_row_once() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let rotated = alice.space(100, &mut rng);
        let mut encoded = Vec::new();
        let mut seal_bindings = Vec::new();
        let mut load_bindings = Vec::new();
        for depth in [10, 100] {
            let space = truncated(&rotated, depth);
            BINDINGS_DERIVED.set(0);
            let mut document = owner.seal_document(&space, &[], 0, &mut rng).unwrap();
            seal_bindings.push(BINDINGS_DERIVED.get());
            document.keys.reverse();
            let document = decode_document(&document.encode().unwrap()).unwrap();
            PREFIX_ROWS_ENCODED.set(0);
            BINDINGS_DERIVED.set(0);
            let loaded = owner.load(&document).unwrap();
            load_bindings.push(BINDINGS_DERIVED.get());
            assert!(loaded.rejected.is_empty());
            assert_eq!(loaded.space.unwrap().held().count(), depth + 1);
            encoded.push(PREFIX_ROWS_ENCODED.get());
            assert_verified_history(&owner, &space, depth, &mut rng);
        }
        assert_eq!(encoded, [11, 101]);
        assert_eq!(seal_bindings, [1, 1], "one binding per sealed document");
        assert_eq!(load_bindings, [1, 1], "one binding per opened document");
    }

    // The crypto count is internal. Exercise the same bytes, merge and
    // reopen paths as the client, without requiring its database fixture.
    fn assert_verified_history(
        owner: &StoreOwner<'_>,
        space: &HeldSpace,
        depth: usize,
        rng: &mut dyn RandomSource,
    ) {
        let mut earlier = space.clone();
        earlier.keys.remove(&depth);
        earlier.successors.pop();
        let bytes = owner.seal_stored_document(&earlier, &[], 0, rng).unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), depth);
        let mut earlier = reopened.space.unwrap();
        assert!(reopened.updated_document.is_some());

        earlier.keep(space.clone()).unwrap();
        let bytes = owner.seal_stored_document(&earlier, &[], 0, rng).unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 1, "only the new key");
        assert_eq!(reopened.space.unwrap().held().count(), depth + 1);
        let verified = reopened.updated_document.unwrap();

        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&verified).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 0);
        assert!(reopened.updated_document.is_none());

        let (_, body, authentication) = decode_stored_document(&verified).unwrap();
        let (_, tag) = authentication.unwrap();
        let tampered = encode_verified_document(body, depth as u64 - 1, &tag).unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&tampered).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), depth + 1);
        assert!(reopened.rejected.is_empty());
        assert_eq!(reopened.updated_document.unwrap(), verified);

        // A damaged key fails the whole-document check. The individual
        // record check still identifies the damaged depth and keeps the rest.
        let mut damaged = body.to_vec();
        let signature = b"\"signature\":[";
        let position = damaged
            .windows(signature.len())
            .enumerate()
            .filter(|(_, value)| *value == signature)
            .nth(depth)
            .unwrap()
            .0
            + signature.len();
        let end = position
            + damaged[position..]
                .iter()
                .position(|&byte| byte == b']')
                .unwrap();
        let start = position
            + damaged[position..end]
                .iter()
                .rposition(|&byte| byte == b',')
                .unwrap()
            + 1;
        let replacement = if &damaged[start..end] == b"0" {
            b'1'
        } else {
            b'0'
        };
        damaged.splice(start..end, [replacement]);
        damaged.extend_from_slice(&verified[body.len()..]);
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&damaged).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), depth + 1);
        assert_eq!(
            reopened.rejected,
            [Rejected {
                record: RejectedRecord::Key {
                    index: depth,
                    epoch_id: space.epoch_at(depth).map(str::to_owned),
                },
                reason: Rejection::Signature,
            }]
        );
        assert_eq!(reopened.space.unwrap().held().count(), depth);
        assert!(reopened.updated_document.is_none());

        let mut sparse = space.clone();
        sparse.keys.remove(&(depth - 1));
        let mut base = sparse.clone();
        base.keys.remove(&depth);
        let bytes = owner.seal_stored_document(&base, &[], 0, rng).unwrap();
        let mut base = owner
            .load_stored_document(&bytes)
            .unwrap()
            .unwrap()
            .space
            .unwrap();
        assert_eq!(base.verified_through, Some(depth - 2));
        base.keep(sparse).unwrap();
        let bytes = owner.seal_stored_document(&base, &[], 0, rng).unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(
            KEY_RECORDS_VERIFIED.get(),
            depth,
            "the gap clears the marker"
        );
        assert_eq!(reopened.space.unwrap().verified_through, Some(depth - 2));

        if depth == 10 {
            // Refused and lost creations retain their key for reads but
            // cannot advance the marker, even after repeated reopens.
            for (fate, winning_root) in [
                (super::super::held::CreationFate::NotAccepted, None),
                (
                    super::super::held::CreationFate::Accepted,
                    Some("another root"),
                ),
            ] {
                let mut creation = space.clone();
                creation.successors.clear();
                creation.keys.retain(|&depth, _| depth == 0);
                creation.keys.get_mut(&0).unwrap().mark = KeyMark::Unpublished {
                    transaction: "alice's pending creation".into(),
                };
                let bytes = owner.seal_stored_document(&creation, &[], 0, rng).unwrap();
                let opened = owner.load_stored_document(&bytes).unwrap().unwrap();
                assert!(opened.updated_document.is_none());
                let mut creation = opened.space.unwrap();
                creation.settle(fate, winning_root);
                let bytes = owner.seal_stored_document(&creation, &[], 0, rng).unwrap();
                KEY_RECORDS_VERIFIED.set(0);
                let opened = owner.load_stored_document(&bytes).unwrap().unwrap();
                assert_eq!(KEY_RECORDS_VERIFIED.get(), 1);
                assert_eq!(opened.space.unwrap().mark(0), Some(&KeyMark::Refused));
                assert!(opened.updated_document.is_none());
            }
        }
    }

    /// Bob joined Alice's space after three rotations, so his first key is
    /// at depth 3. His first reopen checks every record and marks them; the
    /// next reopen checks none again.
    #[test]
    fn a_space_held_from_a_later_epoch_is_marked_on_reopen() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let full = alice.space(5, &mut rng);
        let mut space = full.clone();
        space.keys.retain(|&depth, _| depth >= 3);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 3);
        assert_eq!(reopened.space.unwrap().verified_through, Some(5));
        let marked = reopened.updated_document.unwrap();

        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&marked).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 0);
        assert!(reopened.rejected.is_empty());
        assert!(reopened.updated_document.is_none());
        let mut later = reopened.space.unwrap();
        assert_eq!(later.held().count(), 3);

        // An older key found later is below the marked depth: it is checked
        // on its first reopen, with the records the shortened marker no
        // longer covers.
        let mut older = full;
        older.keys.retain(|&depth, _| depth == 1);
        later.keep(older).unwrap();
        let bytes = owner
            .seal_stored_document(&later, &[], 0, &mut rng)
            .unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 4);
        assert!(reopened.rejected.is_empty());
        let space = reopened.space.unwrap();
        assert_eq!(space.held().count(), 4);
        assert_eq!(space.verified_through, Some(1), "the gap at 2 ends the run");
    }

    /// A held space is marked checked through its published run only: a
    /// gap, an unpublished key or a refused key ends it, as on load, so a
    /// document sealed after it is authenticated through that run and its
    /// load checks the keys past it and writes nothing back.
    #[test]
    fn a_space_is_marked_checked_through_its_published_run_only() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let full = alice.space(5, &mut rng);
        assert_eq!(full.held().count(), 6);

        let mut space = full.clone();
        space.mark_checked();
        assert_eq!(space.verified_through, Some(5));

        let mut gap = full.clone();
        gap.keys.remove(&3);
        gap.mark_checked();
        assert_eq!(gap.verified_through, Some(2), "the gap at 3 ends the run");

        let mut unpublished = full.clone();
        unpublished.keys.get_mut(&2).unwrap().mark = KeyMark::Unpublished {
            transaction: "pending".into(),
        };
        unpublished.mark_checked();
        assert_eq!(unpublished.verified_through, Some(1));

        let mut refused = full.clone();
        refused.keys.get_mut(&0).unwrap().mark = KeyMark::Refused;
        refused.mark_checked();
        assert_eq!(refused.verified_through, None);

        // Sealed after it, the document is authenticated through the run:
        // its load checks every key past it and has nothing to write back.
        for (space, unchecked) in [(&gap, 2), (&unpublished, 4), (&refused, 6)] {
            let bytes = owner.seal_stored_document(space, &[], 0, &mut rng).unwrap();
            KEY_RECORDS_VERIFIED.set(0);
            let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
            assert_eq!(KEY_RECORDS_VERIFIED.get(), unchecked);
            assert!(reopened.rejected.is_empty());
            assert!(reopened.updated_document.is_none());
            assert_eq!(
                reopened.space.unwrap().verified_through,
                space.verified_through
            );
        }
    }

    /// Alice reopens her space and keeps the key of one more rotation: the
    /// rewrite seals only that key and reuses the other records byte for
    /// byte. A key whose mark changes is sealed again.
    #[test]
    fn a_rewrite_seals_only_the_changed_keys() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let full = alice.space(10, &mut rng);
        let bytes = owner
            .seal_stored_document(&truncated(&full, 9), &[], 0, &mut rng)
            .unwrap();
        let loaded = owner.load_stored_document(&bytes).unwrap().unwrap();
        let mut space = loaded.space.unwrap();
        space.keep(full).unwrap();

        KEY_RECORDS_SEALED.set(0);
        let (rewritten, sealed) = owner
            .seal_stored_document_reusing(&space, &[], 0, &loaded.sealed, &mut rng)
            .unwrap();
        assert_eq!(KEY_RECORDS_SEALED.get(), 1, "only the new key");
        let before = decode_document(&bytes).unwrap().keys;
        let after = decode_document(&rewritten).unwrap().keys;
        assert_eq!(after.len(), 11);
        assert_eq!(before[..], after[..10]);
        let reopened = owner.load_stored_document(&rewritten).unwrap().unwrap();
        assert!(reopened.rejected.is_empty());
        assert_eq!(reopened.space.unwrap().held().count(), 11);

        space.keys.get_mut(&3).unwrap().mark = KeyMark::Refused;
        KEY_RECORDS_SEALED.set(0);
        let (refused, _) = owner
            .seal_stored_document_reusing(&space, &[], 0, &sealed, &mut rng)
            .unwrap();
        assert_eq!(KEY_RECORDS_SEALED.get(), 1, "only the changed mark");
        let reopened = owner.load_stored_document(&refused).unwrap().unwrap();
        assert!(reopened.rejected.is_empty());
        assert_eq!(reopened.space.unwrap().mark(3), Some(&KeyMark::Refused));
    }

    /// A marker whose tag does not match the bytes is ignored: every record
    /// is checked again, and the reopen writes a correct marker.
    #[test]
    fn a_marker_with_a_wrong_tag_checks_every_record() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let space = alice.space(3, &mut rng);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        let marked = owner
            .load_stored_document(&bytes)
            .unwrap()
            .unwrap()
            .updated_document
            .unwrap();
        let (_, body, verification) = decode_stored_document(&marked).unwrap();
        let (depth, mut tag) = verification.unwrap();
        assert_eq!(depth, 3);
        tag[0] ^= 1;
        let forged = encode_verified_document(body, depth, &tag).unwrap();
        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(&forged).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 4);
        assert!(reopened.rejected.is_empty());
        assert_eq!(reopened.updated_document, Some(marked));
    }

    /// The byte fixture pins the optional field, domain, depth framing and
    /// tag without needing a full lineage or access to real device secrets.
    #[test]
    fn verified_document_bytes_are_pinned() {
        let domain = AppDomain::new("00000000-0000-4000-8000-000000000001", None).unwrap();
        let alice = "a11ce000-0000-5000-8000-00000000a11c";
        let registry = Registry::builtin();
        let suite = registry.select(&MechanismConfig::default()).unwrap();
        let mut rng = FixedRandom(vec![19; 512]);
        let mut device =
            LocalDevice::generate(&suite, &registry, &domain.account(alice).unwrap(), &mut rng)
                .unwrap();
        device.signing = suite.signature.derive_key_pair(&[7; 32]).unwrap();
        let owner = StoreOwner {
            registry: &registry,
            domain: &domain,
            account_id: alice,
            device: &device,
        };
        let body = br#"{"format":"jazz-e2ee-held-space-v1","keys":[],"lineage":null,"revision":0"#;
        assert_eq!(
            StoreOwner::authenticate_document(body, 0, &owner.document_key().unwrap()).unwrap(),
            concat!(
                r#"{"format":"jazz-e2ee-held-space-v1","keys":[],"lineage":null,"revision":0,"verification":["#,
                "0,[193,177,106,141,188,19,163,212,90,200,125,173,69,7,199,145,248,24,30,14,",
                "228,30,126,194,72,236,214,26,184,242,190,55]]}"
            )
            .as_bytes()
        );
    }

    /// A document with the verification field and real records, as Alice's
    /// device writes it on reopen: two published keys, checked through
    /// depth 1. The tag can be
    /// recomputed outside Rust from the signing seed `[7; 32]`.
    #[test]
    fn verified_document_with_records_is_pinned() {
        let mut rng = FixedRandom((0..=255).cycle().take(65_536).collect());
        let mut alice = Alice::new(&mut rng);
        let suite = alice.registry.select(&MechanismConfig::default()).unwrap();
        alice.device.signing = suite.signature.derive_key_pair(&[7; 32]).unwrap();
        let owner = alice.owner();
        let space = alice.space(1, &mut rng);
        let unmarked = owner
            .seal_stored_document(&space, &[], 4, &mut rng)
            .unwrap();
        let marked = owner
            .load_stored_document(&unmarked)
            .unwrap()
            .unwrap()
            .updated_document
            .unwrap();
        let fixture = include_bytes!("fixtures/held-space-v1-verified.json");
        if marked != fixture {
            std::fs::write(
                std::env::temp_dir().join("held-space-v1-verified.json"),
                &marked,
            )
            .unwrap();
        }
        assert_eq!(
            String::from_utf8(marked).unwrap(),
            std::str::from_utf8(fixture).unwrap()
        );

        KEY_RECORDS_VERIFIED.set(0);
        let reopened = owner.load_stored_document(fixture).unwrap().unwrap();
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 0);
        assert!(reopened.rejected.is_empty());
        assert_eq!(reopened.revision, 4);
        assert_eq!(reopened.space.unwrap().held().count(), 2);
    }

    /// Each held key with its depth and mark.
    fn held_keys(space: &HeldSpace) -> Vec<(usize, [u8; 32], KeyMark)> {
        space
            .keys
            .iter()
            .map(|(&depth, entry)| (depth, *entry.key, entry.mark.clone()))
            .collect()
    }

    /// The depths of the key records a stored document holds.
    fn stored_depths(bytes: &[u8]) -> Vec<u64> {
        decode_document(bytes)
            .unwrap()
            .keys
            .iter()
            .map(|record| record.as_ref().unwrap().depth)
            .collect()
    }

    /// The stored bytes of a seal are the encoding of the sealed document
    /// (with the authenticator when the space carries a verified depth),
    /// and its lineage signature verifies over the record's signed bytes.
    #[test]
    fn a_stored_seal_writes_the_sealed_document() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        for rotations in [0, 1, 4] {
            let space = alice.space(rotations, &mut rng);
            let document = owner
                .seal_document(&space, &[], 2, &mut cycling_random())
                .unwrap();
            let lineage = &document.lineage;
            assert_eq!(
                owner
                    .verify(&lineage.signed_bytes().unwrap(), &lineage.signature)
                    .unwrap(),
                Ok(())
            );
            let bytes = owner
                .seal_stored_document(&space, &[], 2, &mut cycling_random())
                .unwrap();
            assert!(bytes == document.encode().unwrap());

            // Reopened, the space carries its verified depth; a record
            // carried over unchanged sits beside the device's own.
            let loaded = owner.load_stored_document(&bytes).unwrap().unwrap();
            let verified = loaded.updated_document.unwrap();
            let space = owner
                .load_stored_document(&verified)
                .unwrap()
                .unwrap()
                .space
                .unwrap();
            let depth = space.verified_through.unwrap();
            let mut carried = owner.seal_key(&space, rotations, &mut rng).unwrap();
            carried.refused = true;
            for carried in [&[][..], std::slice::from_ref(&carried)] {
                let document = owner
                    .seal_document(&space, carried, 3, &mut cycling_random())
                    .unwrap();
                let encoded = document.encode().unwrap();
                let expected = if carried.is_empty() {
                    let key = owner.document_key().unwrap();
                    StoreOwner::authenticate_document(&encoded[..encoded.len() - 1], depth, &key)
                        .unwrap()
                } else {
                    encoded
                };
                let bytes = owner
                    .seal_stored_document(&space, carried, 3, &mut cycling_random())
                    .unwrap();
                assert!(
                    bytes == expected,
                    "{rotations} rotations, {} carried",
                    carried.len()
                );
            }
        }
    }

    /// A reopen whose authenticator verifies does not verify the lineage
    /// signature again; one whose bytes changed under the authenticator
    /// does, and refuses a bad signature; a signing mechanism the registry
    /// no longer routes leaves the lineage unsupported either way.
    #[test]
    fn an_authenticated_reopen_trusts_the_lineage_signature_it_stored() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let space = alice.space(3, &mut rng);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();

        LINEAGE_SIGNATURES_TRUSTED.set(0);
        let first = owner.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(LINEAGE_SIGNATURES_TRUSTED.get(), 0);
        let verified = first.updated_document.unwrap();
        let held: Vec<_> = first
            .space
            .unwrap()
            .held()
            .map(|(depth, _)| depth)
            .collect();

        let again = owner.load_stored_document(&verified).unwrap().unwrap();
        assert_eq!(LINEAGE_SIGNATURES_TRUSTED.get(), 1);
        assert_eq!(again.rejected, []);
        let again: Vec<_> = again
            .space
            .unwrap()
            .held()
            .map(|(depth, _)| depth)
            .collect();
        assert_eq!(again, held);

        // The last byte of the lineage signature, changed under the tag.
        let lineage = verified
            .windows(b"\"lineage\":".len())
            .position(|window| window == b"\"lineage\":")
            .unwrap();
        let signature = lineage
            + verified[lineage..]
                .windows(b"},\"signature\":[".len())
                .position(|window| window == b"},\"signature\":[")
                .unwrap();
        let end = signature
            + verified[signature..]
                .iter()
                .position(|&byte| byte == b']')
                .unwrap();
        let mut tampered = verified.clone();
        tampered[end - 1] = if tampered[end - 1] == b'0' {
            b'1'
        } else {
            b'0'
        };
        LINEAGE_SIGNATURES_TRUSTED.set(0);
        let loaded = owner.load_stored_document(&tampered).unwrap().unwrap();
        assert_eq!(LINEAGE_SIGNATURES_TRUSTED.get(), 0);
        assert_eq!(
            loaded.rejected,
            [Rejected {
                record: RejectedRecord::Lineage,
                reason: Rejection::Signature,
            }]
        );

        let unrouted = Registry::empty();
        let owner = StoreOwner {
            registry: &unrouted,
            ..owner
        };
        for document in [&bytes, &verified] {
            let loaded = owner.load_stored_document(document).unwrap().unwrap();
            assert_eq!(
                loaded.rejected,
                [Rejected {
                    record: RejectedRecord::Lineage,
                    reason: Rejection::Unsupported,
                }]
            );
        }
    }

    /// Reopens `bytes`, checks that nothing is rejected, and returns the
    /// keys held and the document to reopen next (the marked one, if the
    /// reopen marked it).
    fn reopen(owner: &StoreOwner<'_>, bytes: &[u8]) -> (HeldSpace, Vec<u8>) {
        let loaded = owner.load_stored_document(bytes).unwrap().unwrap();
        assert_eq!(loaded.rejected, []);
        let next = loaded.updated_document.unwrap_or_else(|| bytes.to_vec());
        (loaded.space.unwrap(), next)
    }

    /// Saving and then loading a document gives back the same keys and
    /// marks. The generated chains mix ordinary links, recovery rotations,
    /// links that do not open and links of a second mechanism. Each holds
    /// what acquisitions of some of its versions would: a delivered key and
    /// every key its links open. The root may be unpublished or refused.
    #[test]
    fn generated_chains_reload_the_same_keys_and_marks() {
        let mut rng = cycling_random();
        let mut alice = Alice::new(&mut rng);
        alice.registry = wide_registry();
        let owner = alice.owner();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        let (mut kept, mut left_out) = (0, 0);
        for _ in 0..150 {
            let rotations = next(9);
            let links: Vec<Link> = (1..=rotations)
                .map(|depth| match next(8) {
                    0 => Link::Broken,
                    1 => Link::Unrouted,
                    2 if depth >= 2 => Link::Recovery(next(depth - 1)),
                    _ => Link::Predecessor,
                })
                .collect();
            let full = alice.chain(&links, &mut rng);
            let mut held = BTreeSet::new();
            for delivered in 0..=rotations {
                if next(3) != 0 {
                    continue;
                }
                let mut at = delivered;
                while held.insert(at) && at > 0 {
                    match links[at - 1] {
                        Link::Broken => break,
                        Link::Recovery(target) => at = target,
                        Link::Predecessor | Link::Unrouted => at -= 1,
                    }
                }
            }
            let Some(&deepest) = held.last() else {
                continue;
            };
            let mut space = truncated(&full, deepest);
            space.keys.retain(|depth, _| held.contains(depth));
            if let Some(root) = space.keys.get_mut(&0) {
                root.mark = match next(4) {
                    0 => KeyMark::Unpublished {
                        transaction: "alice's creation".into(),
                    },
                    1 => KeyMark::Refused,
                    _ => KeyMark::Published,
                };
            }
            let expected = held_keys(&space);
            let bytes = owner
                .seal_stored_document(&space, &[], 0, &mut rng)
                .unwrap();
            let records = stored_depths(&bytes).len();
            kept += records;
            left_out += expected.len() - records;
            let (reopened, marked) = reopen(&owner, &bytes);
            assert_eq!(held_keys(&reopened), expected, "{links:?} holding {held:?}");
            let (reopened, _) = reopen(&owner, &marked);
            assert_eq!(held_keys(&reopened), expected, "{links:?} holding {held:?}");
            let again = owner
                .seal_stored_document(&reopened, &[], 0, &mut rng)
                .unwrap();
            assert_eq!(stored_depths(&again).len(), records);
            let (reopened, _) = reopen(&owner, &again);
            assert_eq!(held_keys(&reopened), expected, "{links:?} holding {held:?}");
        }
        assert!(
            kept > 0 && left_out > kept,
            "kept {kept}, left out {left_out}"
        );
    }

    /// A record is left out only when the load's walk reproduces that
    /// exact key as published. Alice's chain has a link at 3 that does not
    /// open, and a recovery rotation at 5 that skips version 4; her root is
    /// still unpublished. The document keeps the records of 6 (the
    /// deepest), 4 (no link reaches it), 2 (below the link that does not
    /// open) and 0 (unpublished); after a reopen every key is held again.
    /// A held key that its link does not reproduce keeps its record.
    #[test]
    fn a_record_is_left_out_only_when_the_walk_reproduces_its_key() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let mut space = alice.chain(
            &[
                Link::Predecessor,
                Link::Predecessor,
                Link::Broken,
                Link::Predecessor,
                Link::Recovery(3),
                Link::Predecessor,
            ],
            &mut rng,
        );
        space.keys.get_mut(&0).unwrap().mark = KeyMark::Unpublished {
            transaction: "alice's creation".into(),
        };
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&bytes), [0, 2, 4, 6]);
        let (reopened, _) = reopen(&owner, &bytes);
        assert_eq!(held_keys(&reopened), held_keys(&space));

        space.keys.get_mut(&1).unwrap().key = Zeroizing::new([0xff; 32]);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&bytes), [0, 1, 2, 4, 6]);
    }

    /// A link of a mechanism the reader does not route ends that walk
    /// only, and is not a rejection. Alice's device saved her space under
    /// a registry that routes every link: one record. A runtime without the
    /// second mechanism loads it, rejects nothing and holds the keys down
    /// to that link; its own save of every key keeps the records below the
    /// link. With the mechanism back, every key returns from either
    /// document.
    #[test]
    fn an_unrouted_link_ends_only_its_walk() {
        let mut rng = cycling_random();
        let mut alice = Alice::new(&mut rng);
        alice.registry = wide_registry();
        let wide = alice.owner();
        let builtin = Registry::builtin();
        let narrow = StoreOwner {
            registry: &builtin,
            ..wide
        };
        let space = alice.chain(
            &[
                Link::Predecessor,
                Link::Predecessor,
                Link::Unrouted,
                Link::Predecessor,
                Link::Predecessor,
            ],
            &mut rng,
        );
        let bytes = wide.seal_stored_document(&space, &[], 0, &mut rng).unwrap();
        assert_eq!(stored_depths(&bytes), [5]);
        let (partial, _) = reopen(&narrow, &bytes);
        assert_eq!(partial.keys.keys().copied().collect::<Vec<_>>(), [3, 4, 5]);
        let (reopened, _) = reopen(&wide, &bytes);
        assert_eq!(held_keys(&reopened), held_keys(&space));

        let bytes = narrow
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&bytes), [2, 5]);
        for owner in [&narrow, &wide] {
            let (reopened, _) = reopen(owner, &bytes);
            assert_eq!(held_keys(&reopened), held_keys(&space));
        }
    }

    /// A record is left out only when the saving owner's own load holds
    /// the key it is derived from. Version 1's marker is of a mechanism
    /// only the wide registry routes; its `history` link, to the root, is
    /// built in. Alice's space was loaded wide and holds both keys. A save
    /// by a runtime without that mechanism keeps the root's record: the
    /// load skips record 1 as unsupported and still holds the root, as the
    /// full document gave it. With the mechanism back, both keys return.
    #[test]
    fn a_record_is_kept_when_its_deriving_record_does_not_load() {
        let mut rng = cycling_random();
        let mut alice = Alice::new(&mut rng);
        alice.registry = wide_registry();
        let wide = alice.owner();
        let builtin = Registry::builtin();
        let narrow = StoreOwner {
            registry: &builtin,
            ..wide
        };
        let mut space = alice.chain(&[Link::Predecessor], &mut rng);
        let context = space.successors[0]
            .marker_context(&space.application, &space.scope)
            .unwrap();
        space.successors[0].verification = key_envelope::Sibling(UNROUTED)
            .wrap(&[1; 32], &context, &[0; 32], &mut rng)
            .unwrap();
        let bytes = wide.seal_stored_document(&space, &[], 0, &mut rng).unwrap();
        let (wide_loaded, _) = reopen(&wide, &bytes);
        assert_eq!(held_keys(&wide_loaded), held_keys(&space));

        let bytes = narrow
            .seal_stored_document(&wide_loaded, &[], 0, &mut rng)
            .unwrap();
        let loaded = narrow.load_stored_document(&bytes).unwrap().unwrap();
        assert_eq!(
            loaded
                .rejected
                .iter()
                .map(|rejected| rejected.reason)
                .collect::<Vec<_>>(),
            [Rejection::Unsupported]
        );
        assert_eq!(loaded.unsupported.len(), 1);
        let narrow_loaded = loaded.space.unwrap();
        assert_eq!(held_keys(&narrow_loaded), held_keys(&truncated(&space, 0)));
        assert_eq!(stored_depths(&bytes), [0, 1]);
        let (reopened, _) = reopen(&wide, &bytes);
        assert_eq!(held_keys(&reopened), held_keys(&space));
    }

    /// Rewrites the `history` link of the version at `depth` of `space` to
    /// name `target`'s epoch and wrap `wrapped` under that version's key
    /// (`[depth; 32]`, as [`Alice::chain`] writes it), with the built-in
    /// key wrapper.
    fn relink(
        alice: &Alice,
        space: &mut HeldSpace,
        depth: usize,
        target: usize,
        wrapped: [u8; 32],
        rng: &mut dyn RandomSource,
    ) {
        let suite = alice.registry.select(&MechanismConfig::default()).unwrap();
        let epoch = space.epoch_at(target).unwrap().to_owned();
        let successor = &mut space.successors[depth - 1];
        successor.history_epoch_id = epoch;
        let context = successor
            .history_context(&space.application, &space.scope)
            .unwrap();
        successor.history = suite
            .key_wrap
            .wrap(&[depth as u8; 32], &context, &wrapped, rng)
            .unwrap();
    }

    /// A derived key must pass its version's marker. Version 2's `history`
    /// link opens, but to a key that is not version 1's. Alice holds key 2
    /// only: after a reopen she holds key 2 and nothing below it.
    #[test]
    fn a_link_that_opens_to_a_wrong_key_derives_nothing() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let mut space = alice.chain(&[Link::Predecessor, Link::Predecessor], &mut rng);
        relink(&alice, &mut space, 2, 1, [0xee; 32], &mut rng);
        space.keys.retain(|&depth, _| depth == 2);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&bytes), [2]);
        let (reopened, _) = reopen(&owner, &bytes);
        assert_eq!(held_keys(&reopened), held_keys(&space));
    }

    /// A derived key whose version's marker is of a mechanism the reader
    /// does not route ends that walk, and is not a rejection. Version 1's
    /// marker is of a mechanism only the wide registry routes; Alice holds
    /// key 2 only. A runtime without it holds key 2 alone; with it, every
    /// key returns.
    #[test]
    fn an_unrouted_marker_on_a_derived_key_ends_its_walk() {
        let mut rng = cycling_random();
        let mut alice = Alice::new(&mut rng);
        alice.registry = wide_registry();
        let wide = alice.owner();
        let builtin = Registry::builtin();
        let narrow = StoreOwner {
            registry: &builtin,
            ..wide
        };
        let mut full = alice.chain(&[Link::Predecessor, Link::Predecessor], &mut rng);
        let context = full.successors[0]
            .marker_context(&full.application, &full.scope)
            .unwrap();
        full.successors[0].verification = key_envelope::Sibling(UNROUTED)
            .wrap(&[1; 32], &context, &[0; 32], &mut rng)
            .unwrap();
        let mut space = full.clone();
        space.keys.retain(|&depth, _| depth == 2);
        let bytes = wide.seal_stored_document(&space, &[], 0, &mut rng).unwrap();
        let (partial, _) = reopen(&narrow, &bytes);
        assert_eq!(held_keys(&partial), held_keys(&space));
        let (reopened, _) = reopen(&wide, &bytes);
        assert_eq!(held_keys(&reopened), held_keys(&full));
    }

    /// A `history` link derives only an earlier version's key. Version 2's
    /// link names version 3 and wraps its key; version 4's link does not
    /// open. Alice holds keys 2 and 4: after a reopen she holds those two
    /// only, never key 3.
    #[test]
    fn a_link_to_a_later_version_derives_nothing() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let mut space = alice.chain(
            &[
                Link::Predecessor,
                Link::Predecessor,
                Link::Predecessor,
                Link::Broken,
            ],
            &mut rng,
        );
        relink(&alice, &mut space, 2, 3, [3; 32], &mut rng);
        space.keys.retain(|&depth, _| depth == 2 || depth == 4);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&bytes), [2, 4]);
        let (reopened, _) = reopen(&owner, &bytes);
        assert_eq!(
            reopened.keys.keys().copied().collect::<Vec<_>>(),
            [2, 4],
            "a link names version 3 from version 2"
        );
    }

    /// A depth with a carried record keeps this device's own record, so
    /// that a reader that opens both holds this device's key and mark, not
    /// the carried one's. Alice's root, unpublished in a carried record,
    /// is now published and derived from key 1: the document keeps her
    /// record of it, and a reopen holds it as published.
    #[test]
    fn a_carried_depth_keeps_its_own_record() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let space = alice.chain(&[Link::Predecessor], &mut rng);
        let mut unpublished = truncated(&space, 0);
        unpublished.keys.get_mut(&0).unwrap().mark = KeyMark::Unpublished {
            transaction: "alice's creation".into(),
        };
        let carried = owner.seal_key(&unpublished, 0, &mut rng).unwrap();
        let bytes = owner
            .seal_stored_document(&space, &[carried], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&bytes), [0, 0, 1]);
        let (reopened, _) = reopen(&owner, &bytes);
        assert_eq!(held_keys(&reopened), held_keys(&space));
    }

    /// Saving and reopening look up the version each recovery rotation's
    /// link names once, not by scanning the lineage per link. Every
    /// rotation of Alice's space after the first is a recovery rotation
    /// that skips one version: the save and each reopen visit each epoch of
    /// the lineage at most once, and every key returns.
    #[test]
    fn many_recovery_rotations_look_up_each_epoch_once() {
        const ROTATIONS: usize = 300;
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let links: Vec<Link> = (1..=ROTATIONS)
            .map(|depth| match depth {
                1 => Link::Predecessor,
                _ => Link::Recovery(depth - 2),
            })
            .collect();
        let space = alice.chain(&links, &mut rng);
        EPOCHS_VISITED.set(0);
        let bytes = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert!(
            EPOCHS_VISITED.get() <= ROTATIONS + 1,
            "save visited {} epochs",
            EPOCHS_VISITED.get()
        );
        assert_eq!(
            stored_depths(&bytes),
            [ROTATIONS as u64 - 1, ROTATIONS as u64]
        );
        let mut next = bytes;
        for _ in 0..2 {
            EPOCHS_VISITED.set(0);
            let (reopened, marked) = reopen(&owner, &next);
            assert!(
                EPOCHS_VISITED.get() <= ROTATIONS + 1,
                "reopen visited {} epochs",
                EPOCHS_VISITED.get()
            );
            assert_eq!(held_keys(&reopened), held_keys(&space));
            next = marked;
        }
    }

    /// Saving and reopening no longer cost one record per version: Alice's
    /// space rotated 10 or 100 times seals one record and opens one
    /// envelope on each reopen, and her next rotation seals only the new
    /// key.
    #[test]
    fn a_rotated_space_seals_and_opens_one_record() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        for rotations in [10, 100] {
            let full = alice.chain(&vec![Link::Predecessor; rotations], &mut rng);
            let space = truncated(&full, rotations - 1);
            KEY_RECORDS_SEALED.set(0);
            let mut bytes = owner
                .seal_stored_document(&space, &[], 0, &mut rng)
                .unwrap();
            assert_eq!(KEY_RECORDS_SEALED.get(), 1);
            assert_eq!(stored_depths(&bytes), [rotations as u64 - 1]);
            let mut loaded = None;
            for _ in 0..2 {
                KEY_ENVELOPES_OPENED.set(0);
                let reopened = owner.load_stored_document(&bytes).unwrap().unwrap();
                assert_eq!(KEY_ENVELOPES_OPENED.get(), 1);
                assert_eq!(reopened.rejected, []);
                assert_eq!(reopened.space.as_ref().unwrap().held().count(), rotations);
                bytes = reopened.updated_document.clone().unwrap_or(bytes);
                loaded = Some(reopened);
            }
            let loaded = loaded.unwrap();
            let mut space = loaded.space.unwrap();
            space.keep(full).unwrap();
            KEY_RECORDS_SEALED.set(0);
            let (bytes, _) = owner
                .seal_stored_document_reusing(&space, &[], 0, &loaded.sealed, &mut rng)
                .unwrap();
            assert_eq!(KEY_RECORDS_SEALED.get(), 1, "only the new key");
            assert_eq!(stored_depths(&bytes), [rotations as u64]);
            KEY_ENVELOPES_OPENED.set(0);
            let (reopened, _) = reopen(&owner, &bytes);
            assert_eq!(KEY_ENVELOPES_OPENED.get(), 1);
            assert_eq!(held_keys(&reopened), held_keys(&space));
        }
    }

    /// A runtime that predates derivation loads a document with records
    /// left out: it rejects nothing and holds the keys whose records are
    /// present. Its own rewrite stores one record per key it holds, which
    /// a deriving runtime reads and compacts again.
    #[test]
    fn a_runtime_that_does_not_derive_loads_a_compact_document() {
        let mut rng = cycling_random();
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let space = alice.chain(&[Link::Predecessor; 4], &mut rng);
        let compact = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&compact), [4]);

        DERIVES_HELD_KEYS.set(false);
        let (older, marked) = reopen(&owner, &compact);
        assert_eq!(older.keys.keys().copied().collect::<Vec<_>>(), [4]);
        let (older, _) = reopen(&owner, &marked);
        assert_eq!(older.keys.keys().copied().collect::<Vec<_>>(), [4]);
        let full = owner
            .seal_stored_document(&space, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&full), [0, 1, 2, 3, 4]);
        DERIVES_HELD_KEYS.set(true);

        for bytes in [&compact, &marked, &full] {
            let (reopened, _) = reopen(&owner, bytes);
            assert_eq!(held_keys(&reopened), held_keys(&space));
        }
        let (reopened, _) = reopen(&owner, &full);
        let again = owner
            .seal_stored_document(&reopened, &[], 0, &mut rng)
            .unwrap();
        assert_eq!(stored_depths(&again), [4]);
    }

    /// A document with records left out, as Alice's device writes it on
    /// reopen: four published keys, one record, checked through depth 3.
    /// It is the same format as before derivation: a runtime that does not
    /// derive loads it and rejects nothing.
    #[test]
    fn compact_document_is_pinned() {
        let mut rng = FixedRandom((0..=255).cycle().take(65_536).collect());
        let mut alice = Alice::new(&mut rng);
        let suite = alice.registry.select(&MechanismConfig::default()).unwrap();
        alice.device.signing = suite.signature.derive_key_pair(&[7; 32]).unwrap();
        let owner = alice.owner();
        let space = alice.chain(&[Link::Predecessor; 3], &mut rng);
        let unmarked = owner
            .seal_stored_document(&space, &[], 4, &mut rng)
            .unwrap();
        let marked = owner
            .load_stored_document(&unmarked)
            .unwrap()
            .unwrap()
            .updated_document
            .unwrap();
        let fixture = include_bytes!("fixtures/held-space-v1-compact.json");
        if marked != fixture {
            std::fs::write(
                std::env::temp_dir().join("held-space-v1-compact.json"),
                &marked,
            )
            .unwrap();
        }
        assert_eq!(
            String::from_utf8(marked).unwrap(),
            std::str::from_utf8(fixture).unwrap()
        );
        assert_eq!(stored_depths(fixture), [3]);

        KEY_RECORDS_VERIFIED.set(0);
        let (reopened, _) = reopen(&owner, fixture);
        assert_eq!(KEY_RECORDS_VERIFIED.get(), 0);
        assert_eq!(held_keys(&reopened), held_keys(&space));

        DERIVES_HELD_KEYS.set(false);
        let (older, _) = reopen(&owner, fixture);
        DERIVES_HELD_KEYS.set(true);
        assert_eq!(older.keys.keys().copied().collect::<Vec<_>>(), [3]);
    }

    /// Not a check: times saving and reopening the document of a chain of
    /// `HELD_TIMING_VERSIONS` ordinary rotations (default 1,000), as a
    /// runtime that predates derivation (every record stored) and as this
    /// one. The SPEC §3.8 figures labelled as a local run come from
    /// `cargo test --release -p jazz-e2ee --lib held_document_timing --
    /// --ignored --nocapture`.
    #[test]
    #[ignore = "#1787: timing harness; run manually with --ignored for the SPEC §3.8 figures"]
    fn held_document_timing() {
        use std::time::Instant;
        // A thousand rotations need more random bytes than the fixed source.
        let mut rng = crate::random::OsRandom;
        let alice = Alice::new(&mut rng);
        let owner = alice.owner();
        let versions: usize = std::env::var("HELD_TIMING_VERSIONS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1000);
        let space = alice.chain(&vec![Link::Predecessor; versions], &mut rng);
        for derive in [false, true] {
            DERIVES_HELD_KEYS.set(derive);
            let started = Instant::now();
            let bytes = owner
                .seal_stored_document(&space, &[], 0, &mut rng)
                .unwrap();
            let save = started.elapsed().as_secs_f64() * 1000.0;
            // A reopen after the first one finds the verification marker.
            let marked = owner
                .load_stored_document(&bytes)
                .unwrap()
                .unwrap()
                .updated_document
                .unwrap_or_else(|| bytes.clone());
            let mut times = Vec::new();
            for _ in 0..7 {
                let started = Instant::now();
                let loaded = owner.load_stored_document(&marked).unwrap().unwrap();
                times.push(started.elapsed().as_secs_f64() * 1000.0);
                assert_eq!(loaded.space.unwrap().held().count(), versions + 1);
            }
            times.sort_by(f64::total_cmp);
            eprintln!(
                "versions={versions} derive={derive}: records={} bytes={} save={save:.1}ms \
                 reopen median={:.1}ms min={:.1}ms max={:.1}ms",
                stored_depths(&marked).len(),
                marked.len(),
                times[3],
                times[0],
                times[6],
            );
        }
        DERIVES_HELD_KEYS.set(true);
    }
}
