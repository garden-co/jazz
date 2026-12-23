//! The records each account publication writes (`E2EE_PROTOCOL.md` §2.1–§2.11)
//! and the preconditions that refuse it, as pure functions.
//!
//! Writers seal, wrap and sign with the configured [`Suite`]. Every marker
//! is unwrapped again and every signature verified before records are
//! returned; any failure to read back fresh output, a malformed envelope
//! included, is [`ProtocolError::ProviderFailure`], never a refusal or
//! invalid ciphertext. Writers that need the account key take the
//! [`AccountKey`] key authentication returned, never raw key bytes.

use zeroize::Zeroizing;

use crate::agility::{KeyPair, PublicKey};
use crate::error::Error;
use crate::random::RandomSource;
use crate::registry::{Registry, Suite};

use crate::primitives::slh_dsa::{self, CommitmentKey};

use super::super::commitment::MECHANISM as COMMITMENT_MECHANISM;
use super::super::derive::{self, RecoveryKeys, RecoverySecret};
use super::super::device_account::DeviceAccountIdentity;
use super::super::domain::{AccountDomain, AppDomain};
use super::super::error::{ProtocolError, ProtocolResult, RecoveryFailure, RefusalCode};
use super::super::ids;
use super::super::json;
use super::super::key_crypto::{
    self, Key32, Outcome, Z32, provider_check, random_key, read_back, refuse,
};
use super::super::position::Position;
use super::super::post_quantum::{self, ClassicalKeys, PostQuantumKeys};
use super::super::records::KeyColumns;
use super::super::records::account::{
    AccountAction, AccountIdentity, AccountKind, AccountRoot, AccountSealingKey, AccountSuccessor,
    AccountSuccessorColumns, ChallengeCoordinates, DeviceApproval, DeviceChallenge, DeviceDelivery,
    DeviceKeysRow, DeviceProof, DeviceRemovalRequest, DeviceRequest, LEDGER_VERSION,
    PublicAccountSuccessor, PublicDeviceApproval, RecoveryDelivery, RecoveryRoot, approval_context,
    approval_signed_bytes, challenge_signed_bytes, delivery_marker_context, identity_context,
    nonce_commitment, proof_signed_bytes, recovery_delivery_context, successor_context,
};
use super::super::records::roster::{Commitment, SubjectKind};
use super::super::signing;
use super::key::AccountKey;
use super::ledger::{PrivateAccountLedger, PublicAccountLedger};
use super::published::SubjectKeys;
use super::replay::{AccountReplay, AccountState, roots_held_by};
use std::collections::BTreeSet;
use subtle::ConstantTimeEq;

/// A device's approval nonce `n_R` (§2.5): committed in its request,
/// revealed in its one approval proof. Cleared on drop and never printed.
#[derive(Clone)]
pub struct ApprovalNonce(pub Zeroizing<[u8; 32]>);

impl core::fmt::Debug for ApprovalNonce {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("ApprovalNonce(..)")
    }
}

/// This install's encryption identity in one account domain (§2.1). Its
/// approval nonce answers one challenge (§2.2, §2.5): [`respond`] and
/// [`recovery_approve`] take it, and refuse a further challenge. A device
/// whose attempt failed or was cancelled after that starts again as a new
/// device, with a new ID and request. The runtime persists the nonce's
/// spent state with the device; a copy of a device does not make it usable
/// again.
#[derive(Debug, Clone)]
pub struct LocalDevice {
    pub id: String,
    pub sealing: KeyPair,
    pub signing: KeyPair,
    /// The commitment to the approval nonce, which the request carries.
    pub approval_commitment: [u8; 32],
    /// The approval nonce until a challenge was answered with it.
    pub approval_nonce: Option<ApprovalNonce>,
    /// The post-quantum keys derived from the signing key (§2.13), filled
    /// by [`LocalDevice::with_post_quantum_keys`]; `None` for a signing key
    /// that is not Ed25519.
    pub post_quantum: Option<PostQuantumKeys>,
}

impl LocalDevice {
    /// A new device with the configured mechanisms, checked over `scope`
    /// (the account domain) before it is returned.
    pub fn generate(
        suite: &Suite<'_>,
        registry: &Registry,
        scope: &AccountDomain,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<Self> {
        let id = ids::random_v4(rng)?;
        let nonce = random_key(rng)?;
        let device = Self {
            approval_commitment: nonce_commitment(&id, &nonce[..])?,
            approval_nonce: Some(ApprovalNonce(nonce)),
            id,
            sealing: suite.key_seal.generate_key_pair(rng)?,
            signing: suite.signature.generate_key_pair(rng)?,
            post_quantum: None,
        }
        .with_post_quantum_keys()?
        .allowed_by(registry);
        device.check(suite, registry, scope, rng)?;
        Ok(device)
    }

    /// The device with its post-quantum keys derived from its signing key
    /// (§2.13). Nothing new is stored.
    pub fn with_post_quantum_keys(mut self) -> ProtocolResult<Self> {
        self.post_quantum = PostQuantumKeys::for_device(&self.signing)?;
        Ok(self)
    }

    /// The device without its post-quantum keys when `registry` does not
    /// allow both post-quantum mechanisms: an app whose explicit allow-list
    /// leaves them out never publishes or uses them (§2.13).
    pub fn allowed_by(mut self, registry: &Registry) -> Self {
        if registry.key_sealer(post_quantum::SEALING).is_err()
            || registry.signer(post_quantum::SIGNING).is_err()
        {
            self.post_quantum = None;
        }
        self
    }

    /// Every key pair the device opens sealed keys with: its classical
    /// sealing pair, then its X-Wing pair.
    pub fn sealing_pairs(&self) -> Vec<KeyPair> {
        let mut pairs = vec![self.sealing.clone()];
        pairs.extend(self.post_quantum.iter().map(|keys| keys.sealing.clone()));
        pairs
    }

    /// The key pair the device signs a record with in `state` (§2.13): its
    /// composite pair when the stage is not `accept` and that key counts
    /// for the device, else its classical pair.
    pub fn signer(&self, state: &AccountState) -> &KeyPair {
        subject_signer(
            &self.signing,
            self.post_quantum.as_ref(),
            state.device_keys(&self.id),
            &state.stage,
        )
    }

    /// The local check (§2.1): a seal/open and a sign/verify over
    /// `UTF8("jazz.e2ee.local-device-check.v1\0" ‖ scope)`.
    pub fn check(
        &self,
        suite: &Suite<'_>,
        registry: &Registry,
        scope: &AccountDomain,
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<()> {
        let bytes = derive::local_device_check(scope.as_str());
        let probe = random_key(rng)?;
        let sealed = suite.seal_to(
            core::slice::from_ref(&self.sealing.public),
            &bytes,
            &probe,
            rng,
        )?;
        key_crypto::check_sealed(
            registry,
            core::slice::from_ref(&self.sealing),
            &bytes,
            &sealed,
            &probe,
        )?;
        key_crypto::sign(registry, &self.signing, &bytes)?;
        Ok(())
    }

    pub fn keys(&self) -> KeyColumns {
        KeyColumns::new(&self.sealing.public, &self.signing.public)
    }

    /// The request row (§2.2): row ID = device ID, with the commitment to
    /// the device's approval nonce.
    pub fn request(&self) -> DeviceRequest {
        DeviceRequest {
            id: self.id.clone(),
            keys: self.keys(),
            nonce_commitment: self.approval_commitment.to_vec(),
        }
    }

    /// The public projection of the request's keys.
    pub fn keys_row(&self, rng: &mut dyn RandomSource) -> ProtocolResult<DeviceKeysRow> {
        Ok(DeviceKeysRow {
            id: ids::random_v4(rng)?,
            device_id: self.id.clone(),
            keys: self.keys(),
        })
    }

    /// Whether `request` is this device's request with its keys and nonce
    /// commitment.
    pub fn matches(&self, request: &DeviceRequest) -> bool {
        *request == self.request()
    }
}

/// The pair a subject signs with (§2.13): its composite pair when `stage`
/// is not `accept` and its counting composite key is this pair's, else its
/// classical pair.
fn subject_signer<'k>(
    classical: &'k KeyPair,
    post_quantum: Option<&'k PostQuantumKeys>,
    published: Option<&SubjectKeys>,
    stage: &ClassicalKeys,
) -> &'k KeyPair {
    match (
        post_quantum,
        published.and_then(|keys| keys.signing.as_ref()),
    ) {
        (Some(keys), Some(counted))
            if stage.signs_with_composite() && counted.key == keys.signing.public =>
        {
            &keys.signing
        }
        _ => classical,
    }
}

/// A subject's counting X-Wing key.
fn x_wing(keys: Option<&SubjectKeys>) -> Option<&PublicKey> {
    keys.and_then(|keys| keys.sealing.as_ref())
        .map(|key| &key.key)
}

/// What a writer for one account needs: the configured mechanisms, the
/// registry to read back with, and the account's domain.
#[derive(Clone, Copy)]
pub struct AccountWriter<'a> {
    /// The recovery root derived from the account secret, if available.
    /// The standard client derives this ID. The writer trusts raw callers to
    /// supply it and does not verify its derivation (§2.9).
    pub account_secret_root_id: Option<&'a str>,
    pub suite: Suite<'a>,
    pub registry: &'a Registry,
    pub domain: &'a AppDomain,
    pub account_id: &'a str,
}

impl AccountWriter<'_> {
    fn application(&self) -> ProtocolResult<AccountDomain> {
        self.domain.account(self.account_id)
    }

    /// Seals to a subject under `stage` (§2.13): to its X-Wing key when it
    /// has one, else (unless the stage refuses classical keys) to
    /// `classical`.
    #[allow(clippy::too_many_arguments)]
    fn seal_to(
        &self,
        stage: &ClassicalKeys,
        x_wing: Option<&PublicKey>,
        classical: &PublicKey,
        context: &[u8],
        key: &[u8; 32],
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<Vec<u8>> {
        let advertised: Vec<PublicKey> = x_wing.into_iter().chain([classical]).cloned().collect();
        key_crypto::seal_preferring(
            self.registry,
            &advertised,
            &stage.sealing_preference(self.suite.key_seal.mechanism()),
            context,
            key,
            rng,
        )
    }

    /// Seals to a device of `state`'s account.
    fn seal_to_device(
        &self,
        state: &AccountState,
        device_id: &str,
        classical: &PublicKey,
        context: &[u8],
        key: &[u8; 32],
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<Vec<u8>> {
        self.seal_to(
            &state.stage,
            x_wing(state.device_keys(device_id)),
            classical,
            context,
            key,
            rng,
        )
    }

    /// `wrap(K, C, p)` with the configured key wrapper, read back.
    fn wrap(
        &self,
        key: &[u8; 32],
        context: &[u8],
        payload: &[u8; 32],
        rng: &mut dyn RandomSource,
    ) -> ProtocolResult<Vec<u8>> {
        key_crypto::wrap(
            &self.suite,
            self.registry,
            key,
            context,
            payload,
            rng,
            |_| ProtocolError::ProviderFailure,
        )
    }

    /// Signs with `key` (whose mechanism must be registered) and verifies
    /// the signature again.
    fn sign(&self, key: &KeyPair, bytes: &[u8]) -> ProtocolResult<Vec<u8>> {
        key_crypto::sign(self.registry, key, bytes)
    }

    fn check_device_request(
        &self,
        device: &LocalDevice,
        public: &PublicAccountLedger,
        private: &PrivateAccountLedger,
    ) -> ProtocolResult<()> {
        let mut requests = private
            .requests
            .iter()
            .filter(|request| request.row.id == device.id);
        let (Some(request), None) = (requests.next(), requests.next()) else {
            return refuse(RefusalCode::NoDeviceRequest);
        };
        let mut projections = public
            .keys
            .iter()
            .filter(|key| key.row.device_id == device.id)
            .peekable();
        if !device.matches(&request.row)
            || projections.peek().is_none()
            || !projections.all(|key| key.row.matches(&request.row))
        {
            return refuse(RefusalCode::DeviceKeysMismatch);
        }
        Ok(())
    }
}

/// A new account root: its private identity, its public root, the sealing
/// key record of its epoch (§2.12) and the epoch key. The key is never
/// printed.
#[derive(Debug)]
pub struct RootRecords {
    pub identity: AccountIdentity,
    pub root: AccountRoot,
    pub account_key: AccountSealingKey,
    pub key: Key32,
}

/// Permission to write a root of `generation`, granted only by
/// [`check_bootstrap`] (generation 0) or [`check_reset`] (`g + 1`) for one
/// device.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RootPermit {
    device_id: String,
    generation: u64,
    stage: ClassicalKeys,
    /// The device's counting post-quantum keys at the check.
    device_keys: SubjectKeys,
}

impl RootPermit {
    pub fn generation(&self) -> u64 {
        self.generation
    }
}

/// Bootstrap preconditions (§2.3): no account evidence of any kind, and
/// exactly one request of this device with matching keys and at least one
/// matching key projection.
pub fn check_bootstrap(
    writer: &AccountWriter<'_>,
    device: &LocalDevice,
    public: &PublicAccountLedger,
    private: &PrivateAccountLedger,
) -> ProtocolResult<RootPermit> {
    check_bootstrap_under(writer, ClassicalKeys::Accept, device, public, private)
}

/// [`check_bootstrap`] under `stage` (§2.13): the root's key is sealed to
/// the device's X-Wing key, and the epoch gets an X-Wing sealing key
/// record, when the device's post-quantum keys count.
pub fn check_bootstrap_under(
    writer: &AccountWriter<'_>,
    stage: ClassicalKeys,
    device: &LocalDevice,
    public: &PublicAccountLedger,
    private: &PrivateAccountLedger,
) -> ProtocolResult<RootPermit> {
    if !public.is_empty() || private.has_history() {
        return refuse(RefusalCode::AccountHasHistory);
    }
    writer.check_device_request(device, public, private)?;
    let replay = AccountReplay::new(public, writer.domain, writer.registry)?.with_stage(stage);
    let device_keys = (*replay.device_keys(&device.id)?).clone();
    Ok(RootPermit {
        device_id: device.id.clone(),
        generation: 0,
        stage,
        device_keys,
    })
}

/// How the account signs in, and whether the application allows resets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetPolicy {
    pub device_account: bool,
    pub allow_account_reset: bool,
}

/// Reset preconditions (§2.11): an app-authenticated session, reset
/// allowed, a canonical `app` root (`state`; an account whose root is
/// `device-account` never resets, whoever signs in), this device's request
/// matching its keys, and this device not active in the current generation.
pub fn check_reset(
    writer: &AccountWriter<'_>,
    policy: ResetPolicy,
    state: &AccountState,
    device: &LocalDevice,
    public: &PublicAccountLedger,
    private: &PrivateAccountLedger,
) -> ProtocolResult<RootPermit> {
    if policy.device_account
        || !policy.allow_account_reset
        || state.root.row.kind != AccountKind::App
    {
        return refuse(RefusalCode::AccountResetNotAllowed);
    }
    writer.check_device_request(device, public, private)?;
    if state.is_active(&device.id) {
        return refuse(RefusalCode::ResetDeviceActive);
    }
    let generation = state
        .generation
        .checked_add(1)
        .ok_or(ProtocolError::InvalidRecord("generation overflow"))?;
    Ok(RootPermit {
        device_id: device.id.clone(),
        generation,
        stage: state.stage,
        device_keys: state.device_keys(&device.id).cloned().unwrap_or_default(),
    })
}

/// What authenticates a new account root (§2.3).
#[derive(Debug, Clone, Copy)]
pub enum RootAuthority<'a> {
    /// An account of the application's own sign-in: the root is
    /// authenticated only by its author.
    App,
    /// A device account: the root is signed by the identity, whose key
    /// must derive the account ID.
    DeviceAccount(&'a DeviceAccountIdentity),
}

/// The identity, public root and sealing key record `permit` allows for
/// `device` (§2.3; at `g + 1` the reset of §2.11, whose identity has a
/// random ID), of the kind `authority` gives. Both envelopes are opened
/// again and every signature is verified before the records are returned.
pub fn account_root(
    writer: &AccountWriter<'_>,
    device: &LocalDevice,
    permit: &RootPermit,
    authority: RootAuthority<'_>,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<RootRecords> {
    if permit.device_id != device.id {
        return refuse(RefusalCode::NoDeviceRequest);
    }
    if let RootAuthority::DeviceAccount(identity) = authority
        && identity.account_id(writer.domain).as_deref() != Some(writer.account_id)
    {
        return refuse(RefusalCode::DeviceAccountIdentityMismatch);
    }
    let generation = permit.generation;
    let application = writer.application()?;
    let identity_id = if generation == 0 {
        writer.account_id.to_owned()
    } else {
        ids::random_v4(rng)?
    };
    let epoch_id = ids::random_v4(rng)?;
    let key = random_key(rng)?;
    let envelope_context = identity_context(
        &application,
        writer.account_id,
        &identity_id,
        &epoch_id,
        "envelope",
        &device.id,
    )?;
    let envelope = writer.seal_to(
        &permit.stage,
        x_wing(Some(&permit.device_keys)),
        &device.sealing.public,
        &envelope_context,
        &key,
        rng,
    )?;
    key_crypto::check_sealed(
        writer.registry,
        &device.sealing_pairs(),
        &envelope_context,
        &envelope,
        &key,
    )?;
    let marker_context = identity_context(
        &application,
        writer.account_id,
        &identity_id,
        &epoch_id,
        "verification",
        "",
    )?;
    let verification = writer.wrap(&key, &marker_context, &Z32, rng)?;
    let mut root = AccountRoot {
        id: ids::random_v4(rng)?,
        ledger_version: LEDGER_VERSION,
        generation,
        account_id: writer.account_id.to_owned(),
        device_id: device.id.clone(),
        epoch_id: epoch_id.clone(),
        kind: AccountKind::App,
        device_account_public_key: None,
        device_account_signature: None,
    };
    if let RootAuthority::DeviceAccount(identity) = authority {
        root.kind = AccountKind::DeviceAccount;
        root.device_account_public_key = Some(identity.public_key().to_vec());
        root.device_account_signature = Some(Vec::new());
        let bytes = root.signed_bytes(&application, &device.keys())?;
        let signature = identity.sign(&bytes)?;
        provider_check(read_back(super::super::device_account::verify(
            writer.registry,
            identity.public_key(),
            &bytes,
            &signature,
        ))?)?;
        root.device_account_signature = Some(signature);
    }
    let signer = subject_signer(
        &device.signing,
        device.post_quantum.as_ref(),
        Some(&permit.device_keys),
        &permit.stage,
    );
    let account_key = sealing_key_record(
        writer,
        &device.id,
        signer,
        &epoch_id,
        &key,
        // Under `refuse` the root epoch's key is X-Wing at once; otherwise
        // it is classical, so members on older releases can seal to the new
        // account, and the upgrade rotation follows (§2.13).
        permit.stage.refuse_cut().is_some() && permit.device_keys.sealing.is_some(),
        rng,
    )?;
    Ok(RootRecords {
        identity: AccountIdentity {
            id: identity_id,
            ledger_version: LEDGER_VERSION,
            generation,
            device_id: device.id.clone(),
            epoch_id: epoch_id.clone(),
            envelope,
            verification,
        },
        root,
        account_key,
        key: key.into(),
    })
}

/// The sealing key record of account epoch `epoch_id` with key `key`
/// (§2.12), signed by device `signer_id` with `signer`: of X-Wing when
/// `post_quantum` (every device the key was delivered to got it under its
/// X-Wing key, §2.13), else of the selected key sealing mechanism.
fn sealing_key_record(
    writer: &AccountWriter<'_>,
    signer_id: &str,
    signer: &KeyPair,
    epoch_id: &str,
    key: &[u8; 32],
    post_quantum: bool,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<AccountSealingKey> {
    let sealer = if post_quantum {
        writer.registry.key_sealer(post_quantum::SEALING)?
    } else {
        writer.suite.key_seal
    };
    let pair = derive::account_sealing_key_pair(sealer, key)?;
    let mut record = AccountSealingKey {
        id: ids::random_v4(rng)?,
        account_id: writer.account_id.to_owned(),
        epoch_id: epoch_id.to_owned(),
        signer_id: signer_id.to_owned(),
        mechanism: pair.public.mechanism.id.clone(),
        version: pair.public.mechanism.version,
        public_key: pair.public.bytes.clone(),
        signature: Vec::new(),
    };
    let bytes = record.signed_bytes(&writer.application()?)?;
    record.signature = writer.sign(signer, &bytes)?;
    Ok(record)
}

/// A challenge and the secret it seals, kept only in memory and never
/// printed.
pub struct Challenge {
    pub challenge: DeviceChallenge,
    pub secret: Zeroizing<[u8; 32]>,
    /// The request the challenge was signed over; [`approve`] completes
    /// the challenge for this request only.
    pub request: DeviceRequest,
}

impl core::fmt::Debug for Challenge {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Challenge")
            .field("challenge", &self.challenge)
            .field("secret", &"..")
            .finish()
    }
}

/// Fails unless `key` authenticated the current epoch of `state`, against a
/// state with the same accepted approvals: a key authenticated at an earlier
/// read, before an approval this state includes, is refused and must be
/// authenticated again (a rotation from it would brick the account).
fn current_key<'k>(state: &AccountState, key: &'k AccountKey) -> ProtocolResult<&'k [u8; 32]> {
    if key.epoch_id() == state.epoch_id()
        && key.authenticated().public_approval_ids == state.current_approval_ids()
    {
        Ok(key.key())
    } else {
        Err(ProtocolError::AccountKeyUnavailable)
    }
}

/// Challenge (§2.5 step 1), by an active approver to a requester that is
/// not removed and whose request matches its published keys.
pub fn challenge(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    approver: &LocalDevice,
    requester: &DeviceRequest,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<Challenge> {
    if !state.is_active(&approver.id) {
        return refuse(RefusalCode::DeviceNotActive);
    }
    if state.is_removed(&requester.id) {
        return refuse(RefusalCode::DeviceRemoved);
    }
    if state.keys.get(&requester.id) != Some(&requester.keys) {
        return refuse(RefusalCode::DeviceKeysMismatch);
    }
    let application = writer.application()?;
    let secret = random_key(rng)?;
    let id = ids::random_v4(rng)?;
    let challenge = signed_challenge(
        writer,
        state,
        &application,
        &id,
        approver,
        requester,
        &secret,
        rng,
    )?;
    Ok(Challenge {
        challenge,
        secret,
        request: requester.clone(),
    })
}

/// A challenge row signed by `approver` over the requester keys and nonce
/// commitment it was shown, with its nonce `n_A` (§2.5).
#[allow(clippy::too_many_arguments)]
fn signed_challenge(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    application: &AccountDomain,
    id: &str,
    approver: &LocalDevice,
    requester: &DeviceRequest,
    secret: &[u8; 32],
    rng: &mut dyn RandomSource,
) -> ProtocolResult<DeviceChallenge> {
    let epoch_id = state.epoch_id();
    let coordinates = ChallengeCoordinates {
        id,
        device_id: &requester.id,
        epoch_id,
    };
    let context = approval_context(application, writer.account_id, coordinates, "challenge")?;
    let envelope = writer.seal_to_device(
        state,
        &requester.id,
        &requester.keys.sealing_key(),
        &context,
        secret,
        rng,
    )?;
    let nonce = random_key(rng)?;
    let bytes = challenge_signed_bytes(
        application,
        writer.account_id,
        coordinates,
        &approver.id,
        requester,
        &envelope,
        &nonce[..],
    )?;
    Ok(DeviceChallenge {
        id: id.to_owned(),
        device_id: requester.id.clone(),
        epoch_id: epoch_id.to_owned(),
        signer_id: approver.id.clone(),
        signature: writer.sign(approver.signer(state), &bytes)?,
        envelope,
        nonce: nonce.to_vec(),
    })
}

/// Response (§2.5 step 2): the requester checks that an active device of
/// the account signed the challenge over the requester's own keys
/// (`invalid-challenge` otherwise: the approver was shown other keys), opens
/// the secret and proves possession of both its keys.
pub fn respond(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    device: &mut LocalDevice,
    challenge: &DeviceChallenge,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<DeviceProof> {
    if challenge.device_id != device.id || challenge.epoch_id != state.epoch_id() {
        return refuse(RefusalCode::StaleChallenge);
    }
    if challenge.validate().is_err() || !state.is_active(&challenge.signer_id) {
        return refuse(RefusalCode::InvalidChallenge);
    }
    let bytes = challenge_signed_bytes(
        &writer.application()?,
        writer.account_id,
        challenge.coordinates(),
        &challenge.signer_id,
        &device.request(),
        &challenge.envelope,
        &challenge.nonce,
    )?;
    if !state.verify_device(
        writer.registry,
        &challenge.signer_id,
        &bytes,
        &challenge.signature,
    )? {
        return refuse(RefusalCode::InvalidChallenge);
    }
    // The nonce answers one challenge only: a second would let whoever
    // sent the first search for a challenge nonce matching another code.
    let Some(nonce) = device.approval_nonce.take() else {
        return refuse(RefusalCode::InvalidChallenge);
    };
    prove(writer, state, device, challenge, &nonce, rng)
}

/// A failure to read an envelope of the approval exchange (the challenge's
/// sealed secret, the proof's wrap): an envelope of a mechanism this reader
/// does not route is an unsupported capability, never an invalid one
/// (§7); anything else stays what it was.
fn envelope_error(error: Error) -> ProtocolError {
    match error {
        Error::UnsupportedFormat => ProtocolError::Unsupported(
            super::super::error::UnsupportedCapability::AccountKeyEnvelope,
        ),
        other => other.into(),
    }
}

/// Opens the challenge's secret and proves possession of both keys. The
/// caller has checked the challenge: [`respond`], or a recovery, where the
/// device wrote its own challenge in this process.
fn prove(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    device: &LocalDevice,
    challenge: &DeviceChallenge,
    nonce: &ApprovalNonce,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<DeviceProof> {
    let application = writer.application()?;
    let coordinates = challenge.coordinates();
    let context = approval_context(&application, writer.account_id, coordinates, "challenge")?;
    let secret = writer
        .registry
        .open_sealed(&device.sealing_pairs(), &context, &challenge.envelope)
        .map_err(envelope_error)?;
    let proof_context = approval_context(&application, writer.account_id, coordinates, "proof")?;
    let proof = writer.wrap(&secret, &proof_context, &Z32, rng)?;
    let nonce = nonce.0.to_vec();
    let bytes = proof_signed_bytes(&application, writer.account_id, coordinates, &proof, &nonce)?;
    Ok(DeviceProof {
        id: challenge.id.clone(),
        challenge_id: challenge.id.clone(),
        signature: writer.sign(device.signer(state), &bytes)?,
        proof,
        nonce,
    })
}

/// The possession check (§2.5 step 3): the proof's nonce opens the
/// request's nonce commitment, the proof unwraps to `Z32` under the secret
/// and its signature verifies under the request's signing key.
/// Anything provably wrong is `invalid-possession-proof`; a provider failure
/// stays one.
pub fn verify_possession(
    writer: &AccountWriter<'_>,
    challenge: &DeviceChallenge,
    proof: &DeviceProof,
    requester: &DeviceRequest,
    secret: &[u8; 32],
) -> ProtocolResult<()> {
    possession(writer, None, challenge, proof, requester, secret)
}

/// [`verify_possession`] in `state`: the proof's signature is checked
/// under the stage (§2.13), with the requester's counting keys.
pub fn verify_possession_in(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    challenge: &DeviceChallenge,
    proof: &DeviceProof,
    requester: &DeviceRequest,
    secret: &[u8; 32],
) -> ProtocolResult<()> {
    possession(writer, Some(state), challenge, proof, requester, secret)
}

fn possession(
    writer: &AccountWriter<'_>,
    state: Option<&AccountState>,
    challenge: &DeviceChallenge,
    proof: &DeviceProof,
    requester: &DeviceRequest,
    secret: &[u8; 32],
) -> ProtocolResult<()> {
    if proof.id != challenge.id
        || proof.challenge_id != challenge.id
        || challenge.device_id != requester.id
        || !bool::from(
            nonce_commitment(&requester.id, &proof.nonce)?[..]
                .ct_eq(&requester.nonce_commitment[..]),
        )
    {
        return refuse(RefusalCode::InvalidPossessionProof);
    }
    let application = writer.application()?;
    let coordinates = challenge.coordinates();
    let context = approval_context(&application, writer.account_id, coordinates, "proof")?;
    match key_crypto::marker(writer.registry, secret, &context, &proof.proof)? {
        Outcome::Ok(()) => {}
        Outcome::Invalid => return refuse(RefusalCode::InvalidPossessionProof),
        Outcome::Unsupported => return Err(envelope_error(Error::UnsupportedFormat)),
    }
    let bytes = proof_signed_bytes(
        &application,
        writer.account_id,
        coordinates,
        &proof.proof,
        &proof.nonce,
    )?;
    let valid = match state {
        None => signing::verify(
            writer.registry,
            &requester.keys.signing_key(),
            &bytes,
            &proof.signature,
        )?,
        Some(state) => super::published::verify_under(
            writer.registry,
            &state.stage,
            state.device_keys(&requester.id),
            &requester.keys.signing_key(),
            Position(u64::MAX),
            &bytes,
            &proof.signature,
        )?,
    };
    if !valid {
        return refuse(RefusalCode::InvalidPossessionProof);
    }
    Ok(())
}

/// The three rows of an approval (§2.5 step 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalRecords {
    pub approval: DeviceApproval,
    pub public: PublicDeviceApproval,
    pub delivery: DeviceDelivery,
}

#[allow(clippy::too_many_arguments)]
fn approval_records(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    approver: &LocalDevice,
    challenge: &DeviceChallenge,
    requester: &DeviceRequest,
    account_key: &AccountKey,
    recovery: Option<&RecoveryKeys>,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<ApprovalRecords> {
    let account_key = current_key(state, account_key)?;
    let application = writer.application()?;
    let coordinates = challenge.coordinates();
    let marker_context =
        approval_context(&application, writer.account_id, coordinates, "approval")?;
    let verification = writer.wrap(account_key, &marker_context, &Z32, rng)?;
    let approval_bytes = approval_signed_bytes(
        &application,
        writer.account_id,
        coordinates,
        &approver.id,
        &verification,
    )?;
    let approval = DeviceApproval {
        id: challenge.id.clone(),
        challenge_id: challenge.id.clone(),
        signer_id: approver.id.clone(),
        signature: writer.sign(approver.signer(state), &approval_bytes)?,
        verification,
    };
    // The public approval shares the challenge's ID, so private
    // verification pairs the two by ID (§2.4).
    let mut public = PublicDeviceApproval {
        id: challenge.id.clone(),
        account_id: writer.account_id.to_owned(),
        epoch_id: state.epoch_id().to_owned(),
        device_id: requester.id.clone(),
        signer_id: approver.id.clone(),
        signature: Vec::new(),
        recovery_root_id: recovery.map(|keys| keys.root_id.clone()),
        recovery_signature: None,
    };
    let public_bytes = public.signed_bytes(&application, &requester.keys)?;
    public.signature = writer.sign(approver.signer(state), &public_bytes)?;
    if let Some(recovery) = recovery {
        let signer = subject_signer(
            &recovery.signing,
            Some(&recovery.post_quantum),
            state.root_keys(&recovery.root_id),
            &state.stage,
        );
        public.recovery_signature = Some(writer.sign(signer, &public_bytes)?);
    }
    let delivery_context =
        approval_context(&application, writer.account_id, coordinates, "delivery")?;
    let envelope = writer.seal_to_device(
        state,
        &requester.id,
        &requester.keys.sealing_key(),
        &delivery_context,
        account_key,
        rng,
    )?;
    let delivery_marker =
        delivery_marker_context(&application, writer.account_id, coordinates, &envelope)?;
    let delivery = DeviceDelivery {
        id: challenge.id.clone(),
        challenge_id: challenge.id.clone(),
        verification: writer.wrap(account_key, &delivery_marker, &Z32, rng)?,
        envelope,
    };
    Ok(ApprovalRecords {
        approval,
        public,
        delivery,
    })
}

/// Completion (§2.5 step 3) by an active approver holding the current
/// account key, after the possession check.
#[allow(clippy::too_many_arguments)]
pub fn approve(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    approver: &LocalDevice,
    challenge: &Challenge,
    proof: &DeviceProof,
    requester: &DeviceRequest,
    account_key: &AccountKey,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<ApprovalRecords> {
    if challenge.challenge.epoch_id != state.epoch_id()
        || challenge.challenge.device_id != requester.id
        || *requester != challenge.request
    {
        return refuse(RefusalCode::StaleChallenge);
    }
    if !state.is_active(&approver.id) {
        return refuse(RefusalCode::DeviceNotActive);
    }
    if state.is_removed(&requester.id) {
        return refuse(RefusalCode::DeviceRemoved);
    }
    verify_possession_in(
        writer,
        state,
        &challenge.challenge,
        proof,
        requester,
        &challenge.secret,
    )?;
    approval_records(
        writer,
        state,
        approver,
        &challenge.challenge,
        requester,
        account_key,
        None,
        rng,
    )
}

/// Every row a recovery restore writes (§2.9): the device challenges,
/// answers and approves itself, and the public approval carries both its
/// own and the recovery root's signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryApprovalRecords {
    pub challenge: DeviceChallenge,
    pub proof: DeviceProof,
    pub records: ApprovalRecords,
}

/// A device's self-approval with recovery keys, given the account key it
/// obtained from a recovery delivery. `None` when the device is already
/// active: nothing is written.
pub fn recovery_approve(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    device: &mut LocalDevice,
    recovery: &RecoveryKeys,
    account_key: &AccountKey,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<Option<RecoveryApprovalRecords>> {
    let root_matches = state.recovery_root(&recovery.root_id).is_some_and(|root| {
        root.row.keys.sealing_key() == recovery.sealing.public
            && root.row.keys.signing_key() == recovery.signing.public
    });
    if !root_matches {
        return Err(ProtocolError::Recovery(RecoveryFailure::RootMismatch));
    }
    if state.is_removed(&device.id) {
        return refuse(RefusalCode::DeviceRemoved);
    }
    if state.is_active(&device.id) {
        return Ok(None);
    }
    // Under `refuse`, the root's signature must be its composite one
    // (§2.13): a root that never published it cannot approve.
    if state.stage.refuse_cut().is_some()
        && state
            .root_keys(&recovery.root_id)
            .is_none_or(|keys| keys.signing.is_none())
    {
        return refuse(RefusalCode::PostQuantumKeyRequired);
    }
    let request = device.request();
    if state.keys.get(&device.id) != Some(&request.keys) {
        return refuse(RefusalCode::DeviceKeysMismatch);
    }
    let application = writer.application()?;
    let id = ids::random_v4(rng)?;
    let secret = random_key(rng)?;
    // Recovery uses a challenge the recovering device signs for itself.
    let challenge = signed_challenge(
        writer,
        state,
        &application,
        &id,
        device,
        &request,
        &secret,
        rng,
    )?;
    let Some(approval_nonce) = device.approval_nonce.take() else {
        return refuse(RefusalCode::InvalidChallenge);
    };
    let proof = prove(writer, state, device, &challenge, &approval_nonce, rng)?;
    verify_possession_in(writer, state, &challenge, &proof, &request, &secret)?;
    let records = approval_records(
        writer,
        state,
        device,
        &challenge,
        &request,
        account_key,
        Some(recovery),
        rng,
    )?;
    Ok(Some(RecoveryApprovalRecords {
        challenge,
        proof,
        records,
    }))
}

/// What an account rotation removes or retires (§2.8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RotationTarget {
    RemoveDevice(String),
    RetireRecoveryRoot(String),
    /// No target: a new epoch for the same devices (`rotate-keys`), so
    /// that the account's key moves to post-quantum keys (§2.13).
    RotateKeys,
}

/// The rows of an account rotation, the sealing key record of its new
/// epoch (§2.12) and its new key, which is never printed.
#[derive(Debug)]
pub struct RotationRecords {
    pub private: AccountSuccessor,
    pub public: PublicAccountSuccessor,
    pub recovery_deliveries: Vec<RecoveryDelivery>,
    pub account_key: AccountSealingKey,
    /// Under `accept`, beside an X-Wing `account_key`: a record of the
    /// selected classical mechanism for the same epoch, so that members on
    /// older releases, which seal only to that mechanism, follow the
    /// rotation (§2.13). Published with the other records.
    pub classical_account_key: Option<AccountSealingKey>,
    pub key: Key32,
}

/// An account rotation (§2.8) by an active author holding the current
/// `account_key`. Members are the active devices minus a removed target; the
/// private revision lists the private approvals of the current epoch that
/// authenticated with the key, the public one the public approvals replay
/// accepted in it. Recovery roots whose key is not of the selected sealing
/// mechanism get no delivery (§0, mechanism agility) and do not block the
/// rotation. The new epoch's sealing key record is signed by the author;
/// under `accept` an X-Wing one has a classical one beside it (§2.13). A
/// device never removes itself (`self-removal`): it generated `K'`, so it
/// would keep the new epoch's key.
pub fn rotate(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    author: &LocalDevice,
    account_key: &AccountKey,
    target: &RotationTarget,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<RotationRecords> {
    if !state.is_active(&author.id) {
        return refuse(RefusalCode::DeviceNotActive);
    }
    let authenticated = account_key.authenticated();
    let account_key = current_key(state, account_key)?;
    // Under `refuse`, frozen devices are left out: they get nothing new
    // (§2.13).
    let mut members: BTreeSet<String> = state
        .active
        .iter()
        .filter(|device| !state.is_frozen(device))
        .cloned()
        .collect();
    let (action, removed, retired) = match target {
        RotationTarget::RemoveDevice(device) => {
            // The author generates K'; a device removing itself would keep
            // it, and every space key later delivered to the account.
            if *device == author.id {
                return refuse(RefusalCode::SelfRemoval);
            }
            if !members.remove(device) {
                return refuse(RefusalCode::TargetNotActive);
            }
            (
                AccountAction::RemoveDevice,
                Some(device.clone()),
                held_recovery_roots(state, device),
            )
        }
        RotationTarget::RetireRecoveryRoot(root) => {
            if state.recovery_root(root).is_none() {
                return refuse(RefusalCode::TargetNotActive);
            }
            if state.root.row.kind == AccountKind::DeviceAccount
                && ids::uuid_version(root) == Some(8)
            {
                match writer.account_secret_root_id {
                    Some(own) if own == root => {
                        return refuse(RefusalCode::DeviceAccountRootRequired);
                    }
                    None => return refuse(RefusalCode::DeviceAccountSecretRequired),
                    Some(_) => {}
                }
            }
            (AccountAction::RetireRecoveryRoot, None, vec![root.clone()])
        }
        RotationTarget::RotateKeys => (AccountAction::RotateKeys, None, Vec::new()),
    };
    let retired_ids = json::encode_root_id_list(&retired)?;
    let application = writer.application()?;
    let account_id = writer.account_id;
    let id = ids::random_v4(rng)?;
    let epoch_id = ids::random_v4(rng)?;
    let key = random_key(rng)?;
    let context = |column: &str, recipient: &str| {
        successor_context(&application, account_id, &id, &epoch_id, column, recipient)
    };
    let mut deliveries = Vec::with_capacity(members.len());
    for member in &members {
        let keys = state
            .keys
            .get(member)
            .ok_or(ProtocolError::Refused(RefusalCode::UnsupportedRecipient))?;
        let envelope = writer.seal_to_device(
            state,
            member,
            &keys.sealing_key(),
            &context("delivery", member)?,
            &key,
            rng,
        )?;
        deliveries.push((member.clone(), envelope));
    }
    // The new epoch's sealing key is X-Wing when every member got the key
    // under its X-Wing key.
    let post_quantum = !deliveries.is_empty()
        && deliveries.iter().all(|(_, envelope)| {
            crate::envelope::parse(envelope)
                .is_ok_and(|(mechanism, _)| mechanism == post_quantum::SEALING)
        });
    let membership = json::encode_id_list(&members)?;
    let private_revision = json::encode_id_list(&authenticated.approval_ids)?;
    let public_revision = json::encode_revision(
        state
            .approvals
            .iter()
            .filter(|approval| approval.row.epoch_id == state.epoch_id())
            .map(|approval| &approval.row.id),
    )?;
    let verification = writer.wrap(&key, &context("verification", "")?, &Z32, rng)?;
    let history = writer.wrap(&key, &context("history", "")?, account_key, rng)?;
    let columns = AccountSuccessorColumns {
        id,
        account_id: account_id.to_owned(),
        predecessor: state.epoch_id().to_owned(),
        epoch_id: epoch_id.clone(),
        signer_id: author.id.clone(),
        action,
        removed_device_id: removed,
        retired_recovery_root_ids: retired_ids,
        membership,
    };
    let mut private = AccountSuccessor {
        columns: columns.clone(),
        revision: private_revision,
        verification,
        history,
        deliveries: json::encode_delivery_map(deliveries)?,
        signature: Vec::new(),
    };
    let signer = author.signer(state);
    private.signature = writer.sign(signer, &private.signed_bytes(&application)?)?;
    let mut public = PublicAccountSuccessor {
        columns,
        revision: public_revision,
        signature: Vec::new(),
    };
    public.signature = writer.sign(signer, &public.signed_bytes(&application)?)?;
    let mut recovery_deliveries = Vec::new();
    for root in &state.recovery_roots {
        if retired.contains(&root.row.id) {
            continue;
        }
        // A root with no key this stage seals to gets no delivery and does
        // not block the rotation.
        match recovery_delivery_for(writer, state, &root.row, None, &epoch_id, &key, rng) {
            Ok(delivery) => recovery_deliveries.push(delivery),
            Err(ProtocolError::Refused(RefusalCode::UnsupportedRecipient)) => {}
            Err(error) => return Err(error),
        }
    }
    let account_key = sealing_key_record(
        writer,
        &author.id,
        signer,
        &epoch_id,
        &key,
        post_quantum,
        rng,
    )?;
    // Under `accept`, members on older releases still seal to this account:
    // an X-Wing epoch also gets a classical record, or they would keep
    // sealing to the previous epoch, which a removed device holds.
    let classical_account_key = if post_quantum && state.stage == ClassicalKeys::Accept {
        Some(sealing_key_record(
            writer, &author.id, signer, &epoch_id, &key, false, rng,
        )?)
    } else {
        None
    };
    Ok(RotationRecords {
        private,
        public,
        recovery_deliveries,
        account_key,
        classical_account_key,
        key: key.into(),
    })
}

/// The recovery roots a removal of `device` must also retire (§2.8): in
/// an app account, every active root whose key pair the device held, the
/// roots it registered and the roots of all its recovery approvals in this
/// generation, by position then ID. The SDK then asks for a new recovery
/// secret backup.
pub fn held_recovery_roots(state: &AccountState, device: &str) -> Vec<String> {
    roots_held_by(
        state.root.row.kind,
        device,
        &state.recovery_roots,
        state.approvals.iter(),
        None,
    )
    .map(|root| root.row.id.clone())
    .collect()
}

/// A removal request for `device` itself (§2.8, stage `account-rotation`):
/// how a device leaves its account, since it never removes itself. Refused
/// unless it is active and the current epoch has another active device to
/// complete the request (`no-other-device`). The device stays an active
/// member, and keeps its keys, until another device removes it.
pub fn removal_request(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    device: &LocalDevice,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<DeviceRemovalRequest> {
    if !state.is_active(&device.id) {
        return refuse(RefusalCode::DeviceNotActive);
    }
    if !state.active.iter().any(|other| *other != device.id) {
        return refuse(RefusalCode::NoOtherDevice);
    }
    let mut request = DeviceRemovalRequest {
        id: ids::random_v4(rng)?,
        account_id: writer.account_id.to_owned(),
        epoch_id: state.epoch_id().to_owned(),
        device_id: device.id.clone(),
        signature: Vec::new(),
    };
    request.signature = writer.sign(
        device.signer(state),
        &request.signed_bytes(&writer.application()?)?,
    )?;
    Ok(request)
}

/// A recovery root registration (§2.9, stage `recovery-root`), signed by an
/// active device at the current epoch.
pub fn recovery_root(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    signer: &LocalDevice,
    recovery: &RecoveryKeys,
) -> ProtocolResult<RecoveryRoot> {
    if !state.is_active(&signer.id) {
        return refuse(RefusalCode::DeviceNotActive);
    }
    let mut root = RecoveryRoot {
        id: recovery.root_id.clone(),
        account_id: writer.account_id.to_owned(),
        signer_id: signer.id.clone(),
        epoch_id: state.epoch_id().to_owned(),
        keys: KeyColumns::new(&recovery.sealing.public, &recovery.signing.public),
        signature: Vec::new(),
    };
    root.signature = writer.sign(
        signer.signer(state),
        &root.signed_bytes(&writer.application()?)?,
    )?;
    Ok(root)
}

/// The SLH-DSA-SHA2-128s public key of the commitment seed `secret` derives
/// for an account at `generation` (§2.9, "Register"), with the ID of the
/// root it commits. Key generation is slow, so a caller that may retry a
/// registration derives this once and reuses it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryCommitmentKey {
    root_id: String,
    generation: u64,
    public: [u8; slh_dsa::PUBLIC_KEY_BYTES],
}

impl RecoveryCommitmentKey {
    pub fn derive(
        secret: &RecoverySecret,
        application: &AccountDomain,
        generation: u64,
    ) -> ProtocolResult<Self> {
        let root_id = RecoveryKeys::derive(secret, application, generation)?.root_id;
        let seed = derive::recovery_commitment_seed(secret, application, generation);
        let (_, public) = CommitmentKey::from_seed(&seed);
        Ok(Self {
            root_id,
            generation,
            public,
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }
}

/// The commitment of the recovery root `secret` derives at `key`'s
/// generation, which must be the account's current one (§2.9, "Register"):
/// `key`, signed by the root's own signing key. It is written with the root,
/// in the root's transaction. A key derived for another root (another
/// secret, account or generation) is refused before anything is signed.
pub fn recovery_commitment(
    writer: &AccountWriter<'_>,
    secret: &RecoverySecret,
    key: &RecoveryCommitmentKey,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<Commitment> {
    let application = writer.application()?;
    let recovery = RecoveryKeys::derive(secret, &application, key.generation)?;
    if recovery.root_id != key.root_id {
        return Err(ProtocolError::Crypto(Error::InvalidInput));
    }
    let mut record = Commitment {
        id: ids::random_v4(rng)?,
        account_id: writer.account_id.to_owned(),
        subject_kind: SubjectKind::RecoveryRoot,
        subject_id: recovery.root_id,
        mechanism: COMMITMENT_MECHANISM.id.to_owned(),
        version: COMMITMENT_MECHANISM.version,
        commitment: key.public.to_vec(),
        signature: Vec::new(),
    };
    record.signature = writer.sign(
        &recovery.signing,
        &record.signed_bytes(&application, key.generation)?,
    )?;
    Ok(record)
}

/// A recovery delivery of the current account key to `root` (§2.9, stage
/// `recovery-delivery`).
pub fn recovery_delivery(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    root: &RecoveryRoot,
    account_key: &AccountKey,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<RecoveryDelivery> {
    let account_key = current_key(state, account_key)?;
    recovery_delivery_for(
        writer,
        state,
        root,
        None,
        state.epoch_id(),
        account_key,
        rng,
    )
}

/// [`recovery_delivery`] by the holder of the root's secret, which
/// publishes the root's post-quantum keys `publishing` in the same
/// transaction (§2.13): the key is sealed to the root's X-Wing key even
/// though it does not count yet at the read. Under `refuse` a new root can
/// only get its delivery this way.
pub fn recovery_delivery_publishing(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    root: &RecoveryRoot,
    publishing: &PostQuantumKeys,
    account_key: &AccountKey,
    rng: &mut dyn RandomSource,
) -> ProtocolResult<RecoveryDelivery> {
    let key = current_key(state, account_key)?;
    let x_wing = Some(&publishing.sealing.public);
    recovery_delivery_for(writer, state, root, x_wing, state.epoch_id(), key, rng)
}

/// A recovery delivery to `root`, sealed to `x_wing` when given, else to
/// the root's counting X-Wing key.
fn recovery_delivery_for(
    writer: &AccountWriter<'_>,
    state: &AccountState,
    root: &RecoveryRoot,
    x_wing: Option<&PublicKey>,
    epoch_id: &str,
    key: &[u8; 32],
    rng: &mut dyn RandomSource,
) -> ProtocolResult<RecoveryDelivery> {
    let mut delivery = RecoveryDelivery {
        id: ids::random_v4(rng)?,
        root_id: root.id.clone(),
        epoch_id: epoch_id.to_owned(),
        envelope: Vec::new(),
    };
    let context = recovery_delivery_context(&writer.application()?, writer.account_id, &delivery)?;
    delivery.envelope = writer.seal_to(
        &state.stage,
        x_wing.or(self::x_wing(state.root_keys(&root.id))),
        &root.keys.sealing_key(),
        &context,
        key,
        rng,
    )?;
    Ok(delivery)
}

/// The rows that publish a subject's post-quantum keys (§2.13): one
/// `__e2ee_commitments` row per key, of the mechanisms in `missing` (the
/// keys that do not count yet), each signed by the subject's classical
/// signing key `classical` over the context of the account's `generation`
/// as of the rows. A subject publishes in the transaction of its key row or
/// registration, or in a later one.
#[allow(clippy::too_many_arguments)]
pub fn post_quantum_key_rows(
    writer: &AccountWriter<'_>,
    generation: u64,
    kind: SubjectKind,
    subject_id: &str,
    classical: &KeyPair,
    keys: &PostQuantumKeys,
    missing: &[crate::envelope::Mechanism<'_>],
    rng: &mut dyn RandomSource,
) -> ProtocolResult<Vec<Commitment>> {
    let application = writer.application()?;
    let mut rows = Vec::new();
    for pair in keys.pairs() {
        let mechanism = pair.public.mechanism.as_mechanism();
        if !missing.contains(&mechanism) {
            continue;
        }
        let mut record = Commitment {
            id: ids::random_v4(rng)?,
            account_id: writer.account_id.to_owned(),
            subject_kind: kind,
            subject_id: subject_id.to_owned(),
            mechanism: mechanism.id.to_owned(),
            version: mechanism.version,
            commitment: pair.public.bytes.clone(),
            signature: Vec::new(),
        };
        record.signature =
            writer.sign(classical, &record.signed_bytes(&application, generation)?)?;
        rows.push(record);
    }
    Ok(rows)
}

/// The mechanisms of the keys a subject still has to publish: those of
/// `published` that do not count (§2.13). Empty when both count, or when
/// the subject is frozen under the stage (its rows would not count).
pub fn missing_post_quantum_keys(
    published: &SubjectKeys,
    stage: &ClassicalKeys,
) -> Vec<crate::envelope::Mechanism<'static>> {
    if published.is_frozen(stage) {
        return Vec::new();
    }
    let mut missing = Vec::new();
    if published.sealing.is_none() {
        missing.push(post_quantum::SEALING);
    }
    if published.signing.is_none() {
        missing.push(post_quantum::SIGNING);
    }
    missing
}
