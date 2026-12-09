use crate::ids::AuthorSubject;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha512};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;
use zeroize::Zeroizing;

const KEY_NAMESPACE: Uuid = Uuid::from_bytes([
    0x6a, 0x61, 0x7a, 0x7a, 0x2d, 0x61, 0x75, 0x74, 0x68, 0x2d, 0x6b, 0x65, 0x79, 0x2d, 0x76, 0x31,
]);

const SIGN_DOMAIN: &str = "jazz-auth-sign-v1";

/// Issuer of self-signed device-account JWTs. The value predates the rename
/// and is signed into every token, so it stays `urn:jazz:local-first`.
pub const DEVICE_ACCOUNT_ISSUER: &str = "urn:jazz:local-first";
pub const ANONYMOUS_ISSUER: &str = "urn:jazz:anonymous";

/// The portable text prefix for a device account or recovery secret.
pub const SECRET_PREFIX: &str = "jazz-auth-v1:";

/// The refusal of a device account secret given as 64 hexadecimal
/// characters, the format hosts passed before `jazz-auth-v1:` text.
pub const LEGACY_HEX_SECRET: &str = "invalid device account secret: got 64 hexadecimal characters, the format of earlier Jazz versions; this build expects `jazz-auth-v1:` followed by 43 unpadded base64url characters. The Jazz JavaScript package and its native or wasm build are probably different versions: install matching versions";

/// The refusal of a device account secret without the `jazz-auth-v1:` prefix.
pub const UNPREFIXED_SECRET: &str = "invalid device account secret: expected `jazz-auth-v1:` followed by 43 unpadded base64url characters";

/// A 32-byte account or recovery secret, wiped on drop.
#[derive(Clone, PartialEq, Eq)]
pub struct DeviceAccountSecret(Zeroizing<[u8; 32]>);

impl std::fmt::Debug for DeviceAccountSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DeviceAccountSecret(..)")
    }
}

impl DeviceAccountSecret {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(Zeroizing::new(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Decode exactly 32 bytes of canonical, unpadded base64url. Text
    /// without the prefix is refused with the format expected, and 64
    /// hexadecimal characters (what hosts passed before this format) as a
    /// likely version mismatch between the host package and this build.
    pub fn parse(text: &str) -> Result<Self, &'static str> {
        let invalid = "invalid device account secret";
        let Some(payload) = text.strip_prefix(SECRET_PREFIX) else {
            return Err(
                if text.len() == 64 && text.bytes().all(|b| b.is_ascii_hexdigit()) {
                    LEGACY_HEX_SECRET
                } else {
                    UNPREFIXED_SECRET
                },
            );
        };
        let payload = Some(payload).filter(|s| s.len() == 43).ok_or(invalid)?;
        let mut bytes = Zeroizing::new([0; 32]);
        URL_SAFE_NO_PAD
            .decode_slice(payload, &mut *bytes)
            .map_err(|_| invalid)?;
        Ok(Self(bytes))
    }

    /// Take ownership of a host's text and wipe it on success or failure.
    pub fn parse_owned(text: String) -> Result<Self, &'static str> {
        Self::parse(&Zeroizing::new(text))
    }

    pub fn format(&self) -> Zeroizing<String> {
        let mut payload = Zeroizing::new([0; 43]);
        URL_SAFE_NO_PAD
            .encode_slice(self.as_bytes(), &mut *payload)
            .expect("32 bytes encode to 43 characters");
        let mut text = Zeroizing::new(String::with_capacity(SECRET_PREFIX.len() + payload.len()));
        text.push_str(SECRET_PREFIX);
        text.push_str(std::str::from_utf8(&*payload).expect("base64url is ASCII"));
        text
    }
}

const KNOWN_SELF_SIGNED_ISSUERS: &[&str] = &[DEVICE_ACCOUNT_ISSUER, ANONYMOUS_ISSUER];

const DEFAULT_MAX_TTL_SECONDS: u64 = 3600;

#[derive(serde::Serialize)]
struct LocalFirstClaims<'a> {
    iss: &'a str,
    sub: &'a str,
    aud: &'a str,
    jazz_pub_key: &'a str,
    iat: u64,
    exp: u64,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalFirstClaimsRaw {
    iss: Option<String>,
    sub: Option<String>,
    aud: Option<String>,
    jazz_pub_key: Option<String>,
    iat: Option<u64>,
    exp: Option<u64>,
}

#[derive(serde::Serialize)]
struct JwtHeader<'a> {
    alg: &'a str,
    typ: &'a str,
}

#[derive(serde::Deserialize)]
struct JwtHeaderRaw {
    alg: Option<String>,
}

#[derive(Debug)]
pub struct VerifiedSelfSigned {
    pub user_id: String,
    pub public_key_bytes: [u8; 32],
    pub issuer: &'static str,
    /// The proof's `exp`, in Unix seconds: it proves nothing from then on.
    pub expires_at: u64,
    /// What signed the proof.
    pub mechanism: SignInMechanism,
}

/// Mint a self-signed JWT using the current system time.
/// Panics on platforms where `SystemTime` is unavailable (e.g. wasm32).
pub fn mint_jazz_self_signed_token(
    seed: &[u8; 32],
    issuer: &'static str,
    audience: &str,
    ttl_seconds: u64,
) -> Result<String, String> {
    let now = current_unix_timestamp_secs()?;
    mint_jazz_self_signed_token_at(seed, issuer, audience, ttl_seconds, now)
}

/// Mint a self-signed JWT with an explicit timestamp (for WASM or testing).
pub fn mint_jazz_self_signed_token_at(
    seed: &[u8; 32],
    issuer: &'static str,
    audience: &str,
    ttl_seconds: u64,
    now_seconds: u64,
) -> Result<String, String> {
    let signing_key = derive_signing_key(seed, SIGN_DOMAIN);
    let verifying_key = signing_key.verifying_key();
    let user_id = user_id_from_public_key(verifying_key.as_bytes());
    let user_id_str = user_id.to_string();

    let pub_key_b64 = URL_SAFE_NO_PAD.encode(verifying_key.as_bytes());

    // Normalize audience: if it's already a UUID use it as-is, otherwise
    // derive a deterministic UUIDv5 (DNS namespace) — matching AppId::from_name.
    let normalized_aud = match Uuid::parse_str(audience) {
        Ok(uuid) => uuid.to_string(),
        Err(_) => Uuid::new_v5(&Uuid::NAMESPACE_DNS, audience.as_bytes()).to_string(),
    };

    let header = JwtHeader {
        alg: "EdDSA",
        typ: "JWT",
    };
    let header_json = serde_json::to_string(&header).map_err(|e| e.to_string())?;
    let header_b64 = URL_SAFE_NO_PAD.encode(header_json.as_bytes());

    let now = now_seconds;
    let exp = now + ttl_seconds;

    let claims = LocalFirstClaims {
        iss: issuer,
        sub: &user_id_str,
        aud: &normalized_aud,
        jazz_pub_key: &pub_key_b64,
        iat: now,
        exp,
    };
    let claims_json = serde_json::to_string(&claims).map_err(|e| e.to_string())?;
    let claims_b64 = URL_SAFE_NO_PAD.encode(claims_json.as_bytes());

    let signing_input = format!("{}.{}", header_b64, claims_b64);
    let signature = signing_key.sign(signing_input.as_bytes());
    let signature_b64 = URL_SAFE_NO_PAD.encode(signature.to_bytes());

    Ok(format!("{}.{}", signing_input, signature_b64))
}

pub fn verify_jazz_self_signed_proof(
    token: &str,
    expected_audience: &str,
) -> Result<VerifiedSelfSigned, String> {
    verify_jazz_self_signed_proof_with_max_ttl_at(
        token,
        expected_audience,
        DEFAULT_MAX_TTL_SECONDS,
        current_unix_timestamp_secs()?,
    )
}

pub fn verify_jazz_self_signed_proof_with_max_ttl(
    token: &str,
    expected_audience: &str,
    max_ttl_seconds: u64,
) -> Result<VerifiedSelfSigned, String> {
    verify_jazz_self_signed_proof_with_max_ttl_at(
        token,
        expected_audience,
        max_ttl_seconds,
        current_unix_timestamp_secs()?,
    )
}

pub fn verify_jazz_self_signed_proof_at(
    token: &str,
    expected_audience: &str,
    now_seconds: u64,
) -> Result<VerifiedSelfSigned, String> {
    verify_jazz_self_signed_proof_with_max_ttl_at(
        token,
        expected_audience,
        DEFAULT_MAX_TTL_SECONDS,
        now_seconds,
    )
}

/// Verify a self-signed client proof and bind it to the exact author the
/// native runtime will use for locally authored rows.
///
/// `claimed_author` is not trusted on its own: it must be the canonical
/// author derived from the signed issuer and public-key-bound subject. This
/// lets public native open configuration keep its ordinary author field on
/// the untrusted parser while admitting the two client-owned Jazz issuers only
/// through a proof that is valid for this app and instant.
pub fn verify_client_runtime_author_at(
    token: &str,
    expected_audience: &str,
    claimed_author: &str,
    now_seconds: u64,
) -> Result<AuthorSubject, String> {
    verify_client_runtime_author_until_at(token, expected_audience, claimed_author, now_seconds)
        .map(|(author, _)| author)
}

/// [`verify_client_runtime_author_at`], with the proof's `exp` (Unix
/// seconds): when what it proves stops being proven.
pub fn verify_client_runtime_author_until_at(
    token: &str,
    expected_audience: &str,
    claimed_author: &str,
    now_seconds: u64,
) -> Result<(AuthorSubject, u64), String> {
    verify_client_runtime_author_founded_until_at(
        token,
        expected_audience,
        None,
        claimed_author,
        now_seconds,
    )
}

/// [`verify_client_runtime_author_until_at`] for a device account founded in
/// `founding`, when that is not the proof's audience: a browser signs its
/// proofs for the endpoint it syncs with, and founds its account under the
/// app id its backend told it (`local_first_founding`). `None` founds in the
/// audience's namespace, as before.
pub fn verify_client_runtime_author_founded_until_at(
    token: &str,
    expected_audience: &str,
    founding: Option<&str>,
    claimed_author: &str,
    now_seconds: u64,
) -> Result<(AuthorSubject, u64), String> {
    verify_client_runtime_author_founded_with_key_until_at(
        token,
        founding,
        claimed_author,
        &SelfSignedCheck::at(expected_audience, now_seconds),
    )
}

/// [`verify_client_runtime_author_founded_until_at`] under `check`.
pub fn verify_client_runtime_author_founded_with_key_until_at(
    token: &str,
    founding: Option<&str>,
    claimed_author: &str,
    check: &SelfSignedCheck<'_>,
) -> Result<(AuthorSubject, u64), String> {
    let founding = match founding.map(str::trim) {
        Some("") => return Err("empty device-account founding namespace".into()),
        Some(founding) => founding,
        None => check.audience,
    };
    let verified = verify_self_signed_proof_with_key_at(token, check)?;
    let expires_at = verified.expires_at;
    let author = AuthorSubject::reserved(verified.issuer, &verified.user_id)
        .map_err(|error| error.to_string())?;
    let claimed =
        AuthorSubject::from_canonical(claimed_author).map_err(|error| error.to_string())?;
    let author = if claimed.account_id().is_some() {
        if verified.issuer != DEVICE_ACCOUNT_ISSUER {
            return Err("only device-account proofs can found accounts".into());
        }
        let app = crate::app_id::AppId::from_string(founding)
            .unwrap_or_else(|_| crate::app_id::AppId::from_name(founding));
        author.with_account(crate::account_registry::device_account_id(
            *app.uuid(),
            &verified.user_id,
        ))
    } else {
        author
    };
    if author.canonical() != claimed_author {
        return Err(format!(
            "self-signed author mismatch: expected {:?}, got {claimed_author:?}",
            author.canonical()
        ));
    }
    Ok((author, expires_at))
}

/// Verify a self-signed client proof using the current system time.
pub fn verify_client_runtime_author(
    token: &str,
    expected_audience: &str,
    claimed_author: &str,
) -> Result<AuthorSubject, String> {
    verify_client_runtime_author_at(
        token,
        expected_audience,
        claimed_author,
        current_unix_timestamp_secs()?,
    )
}

pub fn verify_jazz_self_signed_proof_with_max_ttl_at(
    token: &str,
    expected_audience: &str,
    max_ttl_seconds: u64,
    now_seconds: u64,
) -> Result<VerifiedSelfSigned, String> {
    // Normalize expected audience the same way as minting
    let normalized_expected = match Uuid::parse_str(expected_audience) {
        Ok(uuid) => uuid.to_string(),
        Err(_) => Uuid::new_v5(&Uuid::NAMESPACE_DNS, expected_audience.as_bytes()).to_string(),
    };

    let parts: Vec<&str> = token.splitn(3, '.').collect();
    if parts.len() != 3 {
        return Err("invalid token: expected 3 parts".to_string());
    }
    let (header_b64, claims_b64, sig_b64) = (parts[0], parts[1], parts[2]);

    // Decode and validate header
    let header_bytes = URL_SAFE_NO_PAD
        .decode(header_b64)
        .map_err(|e| format!("header decode: {e}"))?;
    let header: JwtHeaderRaw =
        serde_json::from_slice(&header_bytes).map_err(|e| format!("header parse: {e}"))?;
    if header.alg.as_deref() != Some("EdDSA") {
        return Err(format!("unsupported alg: {:?}", header.alg));
    }

    // Decode and validate claims
    let claims_bytes = URL_SAFE_NO_PAD
        .decode(claims_b64)
        .map_err(|e| format!("claims decode: {e}"))?;
    let claims: LocalFirstClaimsRaw =
        serde_json::from_slice(&claims_bytes).map_err(|e| format!("claims parse: {e}"))?;

    let issuer_str = claims.iss.as_deref().unwrap_or("");
    let matched_issuer = KNOWN_SELF_SIGNED_ISSUERS
        .iter()
        .copied()
        .find(|known| *known == issuer_str)
        .ok_or_else(|| format!("invalid issuer: {:?}", claims.iss))?;

    if claims.aud.as_deref() != Some(normalized_expected.as_str()) {
        return Err(format!(
            "audience mismatch: expected {normalized_expected:?}, got {:?}",
            claims.aud
        ));
    }

    // Extract and decode public key
    let pub_key_b64 = claims
        .jazz_pub_key
        .as_deref()
        .ok_or("missing jazz_pub_key")?;
    let pub_key_bytes_vec = URL_SAFE_NO_PAD
        .decode(pub_key_b64)
        .map_err(|e| format!("pub key decode: {e}"))?;
    if pub_key_bytes_vec.len() != 32 {
        return Err(format!(
            "pub key must be 32 bytes, got {}",
            pub_key_bytes_vec.len()
        ));
    }
    let pub_key_bytes: [u8; 32] = pub_key_bytes_vec.try_into().unwrap();
    let verifying_key =
        VerifyingKey::from_bytes(&pub_key_bytes).map_err(|e| format!("invalid pub key: {e}"))?;

    // Verify signature
    let signing_input = format!("{}.{}", header_b64, claims_b64);
    let sig_bytes_vec = URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|e| format!("sig decode: {e}"))?;
    let sig_bytes: [u8; 64] = sig_bytes_vec
        .try_into()
        .map_err(|_| "signature must be 64 bytes".to_string())?;
    let signature = ed25519_dalek::Signature::from_bytes(&sig_bytes);
    verifying_key
        .verify_strict(signing_input.as_bytes(), &signature)
        .map_err(|e| format!("signature verification failed: {e}"))?;

    // Re-derive user ID and validate sub
    let derived_user_id = user_id_from_public_key(&pub_key_bytes);
    let sub = claims.sub.as_deref().ok_or("missing sub")?;
    if sub != derived_user_id.to_string() {
        return Err(format!(
            "sub mismatch: expected {derived_user_id}, got {sub}"
        ));
    }

    let exp = check_token_times(claims.iat, claims.exp, max_ttl_seconds, now_seconds)?;

    Ok(VerifiedSelfSigned {
        user_id: derived_user_id.to_string(),
        public_key_bytes: pub_key_bytes,
        issuer: matched_issuer,
        expires_at: exp,
        mechanism: SignInMechanism::Ed25519,
    })
}

/// A token's `exp`, once its `iat` is not in the future (60 seconds of skew
/// allowed), its `exp` has not passed and its lifetime is at most
/// `max_ttl_seconds`.
fn check_token_times(
    iat: Option<u64>,
    exp: Option<u64>,
    max_ttl_seconds: u64,
    now: u64,
) -> Result<u64, String> {
    let iat = iat.ok_or("missing iat")?;
    let exp = exp.ok_or("missing exp")?;
    if iat > now + 60 {
        return Err(format!("token issued in the future: iat={iat}, now={now}"));
    }
    if exp <= now {
        return Err(format!("token expired: exp={exp}, now={now}"));
    }
    let ttl = exp.saturating_sub(iat);
    if ttl > max_ttl_seconds {
        return Err(format!("token ttl {ttl}s exceeds max {max_ttl_seconds}s"));
    }
    Ok(exp)
}

/// A UUID audience in any form `Uuid` parses becomes its lowercase hyphenated
/// form; anything else becomes `uuidv5(DNS, audience)`, as `AppId::from_name`.
fn normalize_audience(audience: &str) -> String {
    match Uuid::parse_str(audience) {
        Ok(uuid) => uuid.to_string(),
        Err(_) => Uuid::new_v5(&Uuid::NAMESPACE_DNS, audience.as_bytes()).to_string(),
    }
}

fn current_unix_timestamp_secs() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| e.to_string())
        .map(|duration| duration.as_secs())
}

/// Derive a signing key from a 32-byte seed and a domain string.
/// Uses SHA-512(domain || seed), taking the first 32 bytes as the Ed25519 key material.
pub fn derive_signing_key(seed: &[u8; 32], domain: &str) -> SigningKey {
    let mut hasher = Sha512::new();
    hasher.update(domain.as_bytes());
    hasher.update(seed);
    let hash = hasher.finalize();
    let key_bytes: [u8; 32] = hash[..32].try_into().expect("SHA-512 output is 64 bytes");
    SigningKey::from_bytes(&key_bytes)
}

/// Derive the verifying (public) key from a 32-byte seed using the standard sign domain.
pub fn derive_verifying_key(seed: &[u8; 32]) -> VerifyingKey {
    derive_signing_key(seed, SIGN_DOMAIN).verifying_key()
}

/// Derive a stable UUIDv5 user identity from a 32-byte seed.
/// Derives the signing key for the sign domain, extracts the public key,
/// then produces UUIDv5(KEY_NAMESPACE, public_key_bytes).
pub fn derive_user_id(seed: &[u8; 32]) -> Uuid {
    let verifying_key = derive_verifying_key(seed);
    user_id_from_public_key(verifying_key.as_bytes())
}

/// Whether a subject is admissible for an authenticated session.
///
/// Opaque subjects are deliberately not trimmed or otherwise normalized: a
/// provider owns their spelling, and mapping must use exactly that spelling.
///
/// An admissible subject contains at least one byte other than ASCII space,
/// horizontal tab, line feed, vertical tab, form feed, or carriage return.
/// This intentionally does not treat Unicode whitespace as blank.
pub fn principal_is_nonempty(principal: &str) -> bool {
    principal
        .bytes()
        .any(|byte| !matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r'))
}

/// Deterministically derive a UUIDv5 user id from Ed25519 public key bytes.
fn user_id_from_public_key(pub_key_bytes: &[u8; 32]) -> Uuid {
    Uuid::new_v5(&KEY_NAMESPACE, pub_key_bytes)
}

/// The domain a device-account challenge proof signs under (a signed value,
/// so it keeps its original name), as the TypeScript
/// `signChallenge` (`local-first-auth/identity.ts`).
const CHALLENGE_DOMAIN: &str = "local-first-auth-challenge-v1\0";

/// Sign a challenge a server issued, proving control of the seed's identity
/// for that one challenge (linking a device account to a provider account).
/// Returns `<public key>.<signature>`, both base64url, as TypeScript's
/// `signChallenge`.
pub fn sign_device_account_challenge(seed: &[u8; 32], challenge: &str) -> Result<String, String> {
    if challenge.is_empty() {
        return Err("challenge must be a non-empty string".to_owned());
    }
    let key = derive_signing_key(seed, SIGN_DOMAIN);
    let message = format!("{CHALLENGE_DOMAIN}{challenge}");
    let signature = key.sign(message.as_bytes());
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(key.verifying_key().as_bytes()),
        URL_SAFE_NO_PAD.encode(signature.to_bytes())
    ))
}

/// Verify a [`sign_device_account_challenge`] proof for `challenge`: the
/// device-account user id it proves.
pub fn verify_device_account_challenge(proof: &str, challenge: &str) -> Result<Uuid, String> {
    let invalid = || "invalid device account challenge proof".to_owned();
    let (public_key, signature) = proof.split_once('.').ok_or_else(invalid)?;
    let public_key: [u8; 32] = URL_SAFE_NO_PAD
        .decode(public_key)
        .map_err(|_| invalid())?
        .try_into()
        .map_err(|_| invalid())?;
    let signature: [u8; 64] = URL_SAFE_NO_PAD
        .decode(signature)
        .map_err(|_| invalid())?
        .try_into()
        .map_err(|_| invalid())?;
    let key = VerifyingKey::from_bytes(&public_key).map_err(|_| invalid())?;
    let message = format!("{CHALLENGE_DOMAIN}{challenge}");
    key.verify_strict(
        message.as_bytes(),
        &ed25519_dalek::Signature::from_bytes(&signature),
    )
    .map_err(|_| invalid())?;
    Ok(user_id_from_public_key(&public_key))
}

// Composite (ML-DSA-65 + Ed25519, RFC 10073 `COMPSIG-MLDSA65-Ed25519-SHA512`)
// device-account keys, version 1 of `jazz.sign.mldsa65-ed25519`. Keys and
// signatures are ML-DSA-65 ‖ Ed25519 with no envelope; the Ed25519 half is the
// account's existing key. `tests/fixtures/local-first-composite-v1.json` pins
// every encoding.

pub const DEVICE_ACCOUNT_KEY_MECHANISM: &str = "jazz.sign.mldsa65-ed25519";
pub const DEVICE_ACCOUNT_KEY_VERSION: u32 = 1;
pub const COMPOSITE_PUBLIC_KEY_BYTES: usize = ML_DSA_PUBLIC_KEY_BYTES + 32;
pub const COMPOSITE_SIGNATURE_BYTES: usize = ML_DSA_SIGNATURE_BYTES + 64;
pub const COMPOSITE_TOKEN_CONTEXT: &[u8] = b"jazz-local-first-token-v1";
pub const DEVICE_ACCOUNT_PUBLISH_CONTEXT: &[u8] = b"jazz-local-first-publish-v1";
pub const COMPOSITE_TOKEN_ALG: &str = "ML-DSA-65-Ed25519";
/// How long a publish's `issuedAt` stays acceptable, either way from now.
pub const DEVICE_ACCOUNT_PUBLISH_WINDOW_SECONDS: u64 = 600;

const PQ_SIGN_DOMAIN: &str = "jazz-auth-pq-sign-v1";
const ML_DSA_PUBLIC_KEY_BYTES: usize = 1952;
const ML_DSA_SIGNATURE_BYTES: usize = 3309;
const COMPOSITE_PREFIX: &[u8] = b"CompositeAlgorithmSignatures2025";
const COMPOSITE_LABEL: &[u8] = b"COMPSIG-MLDSA65-Ed25519-SHA512";

/// What signed a self-signed sign-in proof (`proofMechanism`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignInMechanism {
    /// Also what a request that names no mechanism means.
    Ed25519,
    Composite,
}

impl SignInMechanism {
    pub const ED25519: &'static str = "ed25519";
    pub const COMPOSITE: &'static str = "jazz.sign.mldsa65-ed25519/1";

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ed25519 => Self::ED25519,
            Self::Composite => Self::COMPOSITE,
        }
    }

    /// `None` for a mechanism this build does not know.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            Self::ED25519 => Some(Self::Ed25519),
            Self::COMPOSITE => Some(Self::Composite),
            _ => None,
        }
    }
}

/// The ML-DSA-65 key-generation seed (FIPS 204 ξ) an account secret derives:
/// `SHA-512("jazz-auth-pq-sign-v1" ‖ secret)[0..32]`.
pub fn derive_ml_dsa_seed(seed: &[u8; 32]) -> Zeroizing<[u8; 32]> {
    let mut hasher = Sha512::new();
    hasher.update(PQ_SIGN_DOMAIN.as_bytes());
    hasher.update(seed);
    let mut hash = hasher.finalize();
    let mut out = Zeroizing::new([0; 32]);
    out.copy_from_slice(&hash[..32]);
    zeroize::Zeroize::zeroize(hash.as_mut_slice());
    out
}

pub struct CompositeSigningKey {
    ml: ml_dsa::SigningKey<ml_dsa::MlDsa65>,
    ed: SigningKey,
}

impl std::fmt::Debug for CompositeSigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CompositeSigningKey(..)")
    }
}

impl CompositeSigningKey {
    pub fn derive(seed: &[u8; 32]) -> Self {
        let ml_seed = derive_ml_dsa_seed(seed);
        Self {
            ml: ml_dsa::SigningKey::from_seed(&(*ml_seed).into()),
            ed: derive_signing_key(seed, SIGN_DOMAIN),
        }
    }

    pub fn public_key(&self) -> Vec<u8> {
        let ml: &ml_dsa::VerifyingKey<ml_dsa::MlDsa65> = self.ml.as_ref();
        let mut out = Vec::with_capacity(COMPOSITE_PUBLIC_KEY_BYTES);
        out.extend_from_slice(&ml.encode());
        out.extend_from_slice(self.ed.verifying_key().as_bytes());
        out
    }

    /// Deterministic. `context` is at most 255 bytes.
    pub fn sign(&self, context: &[u8], message: &[u8]) -> Result<Vec<u8>, String> {
        let representative = composite_representative(context, message)?;
        let ml = self
            .ml
            .expanded_key()
            .sign_deterministic(&representative, COMPOSITE_LABEL)
            .map_err(|_| "ML-DSA-65 signing failed".to_owned())?;
        let ed = self.ed.sign(&representative);
        let mut out = Vec::with_capacity(COMPOSITE_SIGNATURE_BYTES);
        out.extend_from_slice(&ml.encode());
        out.extend_from_slice(&ed.to_bytes());
        Ok(out)
    }
}

pub fn derive_composite_public_key(seed: &[u8; 32]) -> Vec<u8> {
    CompositeSigningKey::derive(seed).public_key()
}

/// RFC 10073's message representative:
/// `Prefix ‖ Label ‖ len(ctx) ‖ ctx ‖ SHA-512(message)`.
fn composite_representative(context: &[u8], message: &[u8]) -> Result<Vec<u8>, String> {
    let context_len =
        u8::try_from(context.len()).map_err(|_| "composite context over 255 bytes".to_owned())?;
    let mut out = Vec::with_capacity(COMPOSITE_PREFIX.len() + COMPOSITE_LABEL.len() + 1 + 255 + 64);
    out.extend_from_slice(COMPOSITE_PREFIX);
    out.extend_from_slice(COMPOSITE_LABEL);
    out.push(context_len);
    out.extend_from_slice(context);
    out.extend_from_slice(&Sha512::digest(message));
    Ok(out)
}

/// Both halves must verify; junk of any length is `false`.
pub fn verify_composite_signature(
    public_key: &[u8],
    context: &[u8],
    message: &[u8],
    signature: &[u8],
) -> bool {
    if public_key.len() != COMPOSITE_PUBLIC_KEY_BYTES
        || signature.len() != COMPOSITE_SIGNATURE_BYTES
    {
        return false;
    }
    let Ok(representative) = composite_representative(context, message) else {
        return false;
    };
    let (ml_public, ed_public) = public_key.split_at(ML_DSA_PUBLIC_KEY_BYTES);
    let (ml_signature, ed_signature) = signature.split_at(ML_DSA_SIGNATURE_BYTES);
    let ed_public: [u8; 32] = ed_public.try_into().expect("32-byte Ed25519 half");
    let ed_signature: [u8; 64] = ed_signature.try_into().expect("64-byte Ed25519 half");
    let Ok(ed_public) = VerifyingKey::from_bytes(&ed_public) else {
        return false;
    };
    if ed_public
        .verify_strict(
            &representative,
            &ed25519_dalek::Signature::from_bytes(&ed_signature),
        )
        .is_err()
    {
        return false;
    }
    let Ok(ml_signature) = ml_dsa::Signature::<ml_dsa::MlDsa65>::try_from(ml_signature) else {
        return false;
    };
    let ml_public: &ml_dsa::EncodedVerifyingKey<ml_dsa::MlDsa65> =
        ml_public.try_into().expect("1,952-byte ML-DSA-65 half");
    ml_dsa::VerifyingKey::<ml_dsa::MlDsa65>::decode(ml_public).verify_with_context(
        &representative,
        COMPOSITE_LABEL,
        &ml_signature,
    )
}

/// The device-account subject the key's Ed25519 half derives.
pub fn composite_key_subject(public_key: &[u8]) -> Option<String> {
    if public_key.len() != COMPOSITE_PUBLIC_KEY_BYTES {
        return None;
    }
    let ed: &[u8; 32] = public_key[ML_DSA_PUBLIC_KEY_BYTES..].try_into().ok()?;
    Some(user_id_from_public_key(ed).to_string())
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CompositeJwtHeader {
    alg: String,
    typ: String,
    jazz_mech: String,
    jazz_mech_v: u32,
}

#[derive(serde::Serialize)]
struct CompositeClaims<'a> {
    iss: &'a str,
    sub: &'a str,
    aud: &'a str,
    iat: u64,
    exp: u64,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CompositeClaimsRaw {
    iss: Option<String>,
    sub: Option<String>,
    aud: Option<String>,
    iat: Option<u64>,
    exp: Option<u64>,
}

/// A composite sign-in token names its mechanism in its header and carries no
/// key: it is verified against the account's published key.
pub fn mint_jazz_composite_token_at(
    seed: &[u8; 32],
    audience: &str,
    ttl_seconds: u64,
    now_seconds: u64,
) -> Result<String, String> {
    let key = CompositeSigningKey::derive(seed);
    let subject = user_id_from_public_key(key.ed.verifying_key().as_bytes()).to_string();
    let header = serde_json::to_string(&CompositeJwtHeader {
        alg: COMPOSITE_TOKEN_ALG.to_owned(),
        typ: "JWT".to_owned(),
        jazz_mech: DEVICE_ACCOUNT_KEY_MECHANISM.to_owned(),
        jazz_mech_v: DEVICE_ACCOUNT_KEY_VERSION,
    })
    .map_err(|e| e.to_string())?;
    let audience = normalize_audience(audience);
    let claims = serde_json::to_string(&CompositeClaims {
        iss: DEVICE_ACCOUNT_ISSUER,
        sub: &subject,
        aud: &audience,
        iat: now_seconds,
        exp: now_seconds + ttl_seconds,
    })
    .map_err(|e| e.to_string())?;
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header),
        URL_SAFE_NO_PAD.encode(claims)
    );
    let signature = key.sign(COMPOSITE_TOKEN_CONTEXT, signing_input.as_bytes())?;
    Ok(format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature)
    ))
}

/// What a self-signed sign-in token is checked against.
#[derive(Debug, Clone, Copy)]
pub struct SelfSignedCheck<'a> {
    pub audience: &'a str,
    /// The account's published composite key: a composite token without one
    /// is refused as an unknown key.
    pub published_key: Option<&'a [u8]>,
    pub max_ttl_seconds: u64,
    pub now_seconds: u64,
}

impl<'a> SelfSignedCheck<'a> {
    /// No published key, and the default lifetime cap.
    pub fn at(audience: &'a str, now_seconds: u64) -> Self {
        Self {
            audience,
            published_key: None,
            max_ttl_seconds: DEFAULT_MAX_TTL_SECONDS,
            now_seconds,
        }
    }

    pub fn with_key(self, published_key: Option<&'a [u8]>) -> Self {
        Self {
            published_key,
            ..self
        }
    }
}

/// Verify a self-signed sign-in token of either mechanism under `check`.
pub fn verify_self_signed_proof_with_key_at(
    token: &str,
    check: &SelfSignedCheck<'_>,
) -> Result<VerifiedSelfSigned, String> {
    match self_signed_token_mechanism(token) {
        SignInMechanism::Composite => verify_composite_token(
            token,
            check
                .published_key
                .ok_or("unknown key: this account published no device-account key")?,
            check,
        ),
        SignInMechanism::Ed25519 => verify_jazz_self_signed_proof_with_max_ttl_at(
            token,
            check.audience,
            check.max_ttl_seconds,
            check.now_seconds,
        ),
    }
}

/// Read from the header, unchecked: anything not composite is Ed25519, whose
/// verifier refuses what isn't one either.
pub fn self_signed_token_mechanism(token: &str) -> SignInMechanism {
    let header = token
        .split_once('.')
        .and_then(|(header, _)| URL_SAFE_NO_PAD.decode(header).ok())
        .and_then(|header| serde_json::from_slice::<JwtHeaderRaw>(&header).ok());
    match header.and_then(|header| header.alg) {
        Some(alg) if alg == COMPOSITE_TOKEN_ALG => SignInMechanism::Composite,
        _ => SignInMechanism::Ed25519,
    }
}

/// Unchecked: what a verifier looks the published key up by.
pub fn composite_token_claimed_subject(token: &str) -> Result<String, String> {
    let claims = token.split('.').nth(1).ok_or("invalid token")?;
    let claims = URL_SAFE_NO_PAD
        .decode(claims)
        .map_err(|e| format!("claims decode: {e}"))?;
    let claims: CompositeClaimsRaw =
        serde_json::from_slice(&claims).map_err(|e| format!("claims parse: {e}"))?;
    claims.sub.ok_or_else(|| "missing sub".to_owned())
}

/// The key's Ed25519 half must also derive the token's `sub`.
fn verify_composite_token(
    token: &str,
    published_key: &[u8],
    check: &SelfSignedCheck<'_>,
) -> Result<VerifiedSelfSigned, String> {
    let parts: Vec<&str> = token.splitn(3, '.').collect();
    let [header_b64, claims_b64, sig_b64] = parts[..] else {
        return Err("invalid token: expected 3 parts".to_owned());
    };
    let header = URL_SAFE_NO_PAD
        .decode(header_b64)
        .map_err(|e| format!("header decode: {e}"))?;
    let header: CompositeJwtHeader =
        serde_json::from_slice(&header).map_err(|e| format!("header parse: {e}"))?;
    if header.alg != COMPOSITE_TOKEN_ALG
        || header.typ != "JWT"
        || header.jazz_mech != DEVICE_ACCOUNT_KEY_MECHANISM
        || header.jazz_mech_v != DEVICE_ACCOUNT_KEY_VERSION
    {
        return Err(format!(
            "unsupported composite token: {} {} v{}",
            header.alg, header.jazz_mech, header.jazz_mech_v
        ));
    }
    let claims = URL_SAFE_NO_PAD
        .decode(claims_b64)
        .map_err(|e| format!("claims decode: {e}"))?;
    let claims: CompositeClaimsRaw =
        serde_json::from_slice(&claims).map_err(|e| format!("claims parse: {e}"))?;
    if claims.iss.as_deref() != Some(DEVICE_ACCOUNT_ISSUER) {
        return Err(format!("invalid issuer: {:?}", claims.iss));
    }
    let expected = normalize_audience(check.audience);
    if claims.aud.as_deref() != Some(expected.as_str()) {
        return Err(format!(
            "audience mismatch: expected {expected:?}, got {:?}",
            claims.aud
        ));
    }
    let subject = composite_key_subject(published_key).ok_or("invalid published key")?;
    if claims.sub.as_deref() != Some(subject.as_str()) {
        return Err(format!(
            "sub mismatch: expected {subject}, got {:?}",
            claims.sub
        ));
    }
    let signature = URL_SAFE_NO_PAD
        .decode(sig_b64)
        .map_err(|e| format!("sig decode: {e}"))?;
    let signing_input = &token[..header_b64.len() + 1 + claims_b64.len()];
    if !verify_composite_signature(
        published_key,
        COMPOSITE_TOKEN_CONTEXT,
        signing_input.as_bytes(),
        &signature,
    ) {
        return Err("signature verification failed".to_owned());
    }
    let expires_at = check_token_times(
        claims.iat,
        claims.exp,
        check.max_ttl_seconds,
        check.now_seconds,
    )?;
    Ok(VerifiedSelfSigned {
        user_id: subject,
        public_key_bytes: published_key[ML_DSA_PUBLIC_KEY_BYTES..]
            .try_into()
            .expect("32-byte Ed25519 half"),
        issuer: DEVICE_ACCOUNT_ISSUER,
        expires_at,
        mechanism: SignInMechanism::Composite,
    })
}

pub const COMPOSITE_CHALLENGE_CONTEXT: &[u8] = b"jazz-local-first-challenge-v1";

/// [`sign_device_account_challenge`] with the composite key:
/// `<public key>.<signature>`, both base64url.
pub fn sign_device_account_challenge_composite(
    seed: &[u8; 32],
    challenge: &str,
) -> Result<String, String> {
    if challenge.is_empty() {
        return Err("challenge must be a non-empty string".to_owned());
    }
    let key = CompositeSigningKey::derive(seed);
    let message = format!("{CHALLENGE_DOMAIN}{challenge}");
    let signature = key.sign(COMPOSITE_CHALLENGE_CONTEXT, message.as_bytes())?;
    Ok(format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(key.public_key()),
        URL_SAFE_NO_PAD.encode(signature)
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDeviceAccountChallenge {
    pub user_id: Uuid,
    pub mechanism: SignInMechanism,
    /// The caller must check it is the account's published key.
    pub composite_public_key: Option<Vec<u8>>,
}

/// Verify an Ed25519 or a composite challenge proof.
pub fn verify_device_account_challenge_any(
    proof: &str,
    challenge: &str,
) -> Result<VerifiedDeviceAccountChallenge, String> {
    let invalid = || "invalid device account challenge proof".to_owned();
    let (public_key, signature) = proof.split_once('.').ok_or_else(invalid)?;
    if public_key.len() <= 43 {
        return Ok(VerifiedDeviceAccountChallenge {
            user_id: verify_device_account_challenge(proof, challenge)?,
            mechanism: SignInMechanism::Ed25519,
            composite_public_key: None,
        });
    }
    let public_key = URL_SAFE_NO_PAD.decode(public_key).map_err(|_| invalid())?;
    let signature = URL_SAFE_NO_PAD.decode(signature).map_err(|_| invalid())?;
    let message = format!("{CHALLENGE_DOMAIN}{challenge}");
    if !verify_composite_signature(
        &public_key,
        COMPOSITE_CHALLENGE_CONTEXT,
        message.as_bytes(),
        &signature,
    ) {
        return Err(invalid());
    }
    let user_id = composite_key_subject(&public_key)
        .and_then(|subject| Uuid::parse_str(&subject).ok())
        .ok_or_else(invalid)?;
    Ok(VerifiedDeviceAccountChallenge {
        user_id,
        mechanism: SignInMechanism::Composite,
        composite_public_key: Some(public_key),
    })
}

/// The body of a key publish. `signature` signs
/// [`device_account_publish_signing_input`] with the published key itself.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeviceAccountKeyPublish {
    pub mechanism: String,
    pub version: u32,
    /// base64url, unpadded.
    pub public_key: String,
    /// The app's UUID.
    pub audience: String,
    /// Unix seconds.
    pub issued_at: u64,
    /// base64url, unpadded.
    pub signature: String,
}

/// Canonical JSON (sorted keys, no spaces); `subject` is the one the key's
/// Ed25519 half derives.
pub fn device_account_publish_signing_input(
    audience: &str,
    issued_at: u64,
    mechanism: &str,
    public_key: &str,
    subject: &str,
    version: u32,
) -> String {
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Signed<'a> {
        audience: &'a str,
        issued_at: u64,
        mechanism: &'a str,
        public_key: &'a str,
        subject: &'a str,
        version: u32,
    }
    serde_json::to_string(&Signed {
        audience,
        issued_at,
        mechanism,
        public_key,
        subject,
        version,
    })
    .expect("strings and integers serialize")
}

/// `audience` is the app's UUID.
pub fn sign_device_account_key_publish(
    seed: &[u8; 32],
    audience: &str,
    issued_at: u64,
) -> Result<DeviceAccountKeyPublish, String> {
    Uuid::parse_str(audience).map_err(|_| "publish audience must be an app UUID")?;
    let key = CompositeSigningKey::derive(seed);
    let subject = user_id_from_public_key(key.ed.verifying_key().as_bytes()).to_string();
    let public_key = URL_SAFE_NO_PAD.encode(key.public_key());
    let input = device_account_publish_signing_input(
        audience,
        issued_at,
        DEVICE_ACCOUNT_KEY_MECHANISM,
        &public_key,
        &subject,
        DEVICE_ACCOUNT_KEY_VERSION,
    );
    let signature = key.sign(DEVICE_ACCOUNT_PUBLISH_CONTEXT, input.as_bytes())?;
    Ok(DeviceAccountKeyPublish {
        mechanism: DEVICE_ACCOUNT_KEY_MECHANISM.to_owned(),
        version: DEVICE_ACCOUNT_KEY_VERSION,
        public_key,
        audience: audience.to_owned(),
        issued_at,
        signature: URL_SAFE_NO_PAD.encode(signature),
    })
}

/// Tests: a valid publish of a second key for the secret's identity.
#[cfg(any(test, feature = "testing"))]
pub fn sign_device_account_key_publish_with_ml_dsa_seed(
    seed: &[u8; 32],
    ml_dsa_seed: &[u8; 32],
    audience: &str,
    issued_at: u64,
) -> Result<DeviceAccountKeyPublish, String> {
    let key = CompositeSigningKey {
        ml: ml_dsa::SigningKey::from_seed(&(*ml_dsa_seed).into()),
        ed: derive_signing_key(seed, SIGN_DOMAIN),
    };
    let subject = user_id_from_public_key(key.ed.verifying_key().as_bytes()).to_string();
    let public_key = URL_SAFE_NO_PAD.encode(key.public_key());
    let input = device_account_publish_signing_input(
        audience,
        issued_at,
        DEVICE_ACCOUNT_KEY_MECHANISM,
        &public_key,
        &subject,
        DEVICE_ACCOUNT_KEY_VERSION,
    );
    let signature = key.sign(DEVICE_ACCOUNT_PUBLISH_CONTEXT, input.as_bytes())?;
    Ok(DeviceAccountKeyPublish {
        mechanism: DEVICE_ACCOUNT_KEY_MECHANISM.to_owned(),
        version: DEVICE_ACCOUNT_KEY_VERSION,
        public_key,
        audience: audience.to_owned(),
        issued_at,
        signature: URL_SAFE_NO_PAD.encode(signature),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedDeviceAccountKeyPublish {
    pub subject: String,
    pub public_key: Vec<u8>,
}

/// Every variant is the caller's fault (HTTP 400).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DeviceAccountKeyPublishError {
    #[error("unsupported device-account key mechanism {0:?}")]
    UnsupportedMechanism(String),
    #[error("publish audience is not this app")]
    WrongAudience,
    #[error("publish issuedAt is more than ten minutes from now")]
    Stale,
    #[error("invalid device-account public key")]
    InvalidKey,
    #[error("invalid device-account key publish signature")]
    InvalidSignature,
}

/// Verify a publish for `app` at `now_seconds`.
pub fn verify_device_account_key_publish_at(
    publish: &DeviceAccountKeyPublish,
    app: Uuid,
    now_seconds: u64,
) -> Result<VerifiedDeviceAccountKeyPublish, DeviceAccountKeyPublishError> {
    if publish.mechanism != DEVICE_ACCOUNT_KEY_MECHANISM
        || publish.version != DEVICE_ACCOUNT_KEY_VERSION
    {
        return Err(DeviceAccountKeyPublishError::UnsupportedMechanism(format!(
            "{}/{}",
            publish.mechanism, publish.version
        )));
    }
    if Uuid::parse_str(&publish.audience).ok() != Some(app) {
        return Err(DeviceAccountKeyPublishError::WrongAudience);
    }
    if publish.issued_at.abs_diff(now_seconds) > DEVICE_ACCOUNT_PUBLISH_WINDOW_SECONDS {
        return Err(DeviceAccountKeyPublishError::Stale);
    }
    let public_key = URL_SAFE_NO_PAD
        .decode(&publish.public_key)
        .map_err(|_| DeviceAccountKeyPublishError::InvalidKey)?;
    let subject =
        composite_key_subject(&public_key).ok_or(DeviceAccountKeyPublishError::InvalidKey)?;
    let signature = URL_SAFE_NO_PAD
        .decode(&publish.signature)
        .map_err(|_| DeviceAccountKeyPublishError::InvalidSignature)?;
    let input = device_account_publish_signing_input(
        &publish.audience,
        publish.issued_at,
        &publish.mechanism,
        &publish.public_key,
        &subject,
        publish.version,
    );
    if !verify_composite_signature(
        &public_key,
        DEVICE_ACCOUNT_PUBLISH_CONTEXT,
        input.as_bytes(),
        &signature,
    ) {
        return Err(DeviceAccountKeyPublishError::InvalidSignature);
    }
    Ok(VerifiedDeviceAccountKeyPublish {
        subject,
        public_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_challenge_proof_proves_its_seed_for_that_challenge_only() {
        let seed = [9u8; 32];
        let proof = sign_device_account_challenge(&seed, "nonce-1").unwrap();
        assert_eq!(
            verify_device_account_challenge(&proof, "nonce-1").unwrap(),
            derive_user_id(&seed)
        );
        assert!(verify_device_account_challenge(&proof, "nonce-2").is_err());
        assert!(verify_device_account_challenge("junk", "nonce-1").is_err());
        // Another key's signature under this key's name proves nothing.
        let (public_key, _) = proof.split_once('.').unwrap();
        let other = sign_device_account_challenge(&[8u8; 32], "nonce-1").unwrap();
        let (_, other_signature) = other.split_once('.').unwrap();
        let forged = format!("{public_key}.{other_signature}");
        assert!(verify_device_account_challenge(&forged, "nonce-1").is_err());
        assert!(sign_device_account_challenge(&seed, "").is_err());
    }

    /// The proof TypeScript's `signChallenge` makes for the same seed and
    /// challenge (checked against Node's Ed25519 over the same key
    /// derivation): Ed25519 signatures are deterministic.
    #[test]
    fn a_challenge_proof_matches_typescripts() {
        assert_eq!(
            sign_device_account_challenge(&[9u8; 32], "nonce-1").unwrap(),
            "A1uPXwSr13S50jYgA8SsmizcMj7X8nzPP2ZF5kRHTEY.\
             4Jhi3T41b6IRZoE5RJ3RsIcQM8sSW3dzReMniTu4TR5TvN3rtKxe9zkfQLmK6vhGJrKDE-cMnBdTf343VIRyCw"
        );
    }

    fn alice_seed() -> [u8; 32] {
        let mut seed = [0u8; 32];
        seed[0] = 0xAA;
        seed[31] = 0x01;
        seed
    }

    fn bob_seed() -> [u8; 32] {
        let mut seed = [0u8; 32];
        seed[0] = 0xBB;
        seed[31] = 0x02;
        seed
    }

    fn flip_signature_bit(token: &str) -> String {
        let (signing_input, signature_b64) = token
            .rsplit_once('.')
            .expect("minted JWT must contain a signature");
        let mut signature = URL_SAFE_NO_PAD
            .decode(signature_b64)
            .expect("minted JWT signature must be base64url");
        assert_eq!(signature.len(), 64, "Ed25519 signature length");
        signature[0] ^= 1;
        format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    #[test]
    fn same_seed_produces_same_user_id() {
        let id1 = derive_user_id(&alice_seed());
        let id2 = derive_user_id(&alice_seed());
        assert_eq!(id1, id2);
    }

    #[test]
    fn different_seeds_produce_different_user_ids() {
        let alice_id = derive_user_id(&alice_seed());
        let bob_id = derive_user_id(&bob_seed());
        assert_ne!(alice_id, bob_id);
    }

    #[test]
    fn user_id_is_uuid_v5() {
        let id = derive_user_id(&alice_seed());
        assert_eq!(id.get_version_num(), 5);
    }

    #[test]
    fn principal_admission_uses_ascii_whitespace_only() {
        for subject in ["", " \t\n\x0b\x0c\r "] {
            assert!(!principal_is_nonempty(subject), "{subject:?}");
        }
        for subject in ["\u{0085}", "\u{feff}", " subject "] {
            assert!(principal_is_nonempty(subject), "{subject:?}");
        }
    }

    #[test]
    fn derive_verifying_key_is_deterministic() {
        let key1 = derive_verifying_key(&alice_seed());
        let key2 = derive_verifying_key(&alice_seed());
        assert_eq!(key1.as_bytes(), key2.as_bytes());
    }

    #[test]
    fn mint_and_verify_local_first_identity_proof() {
        let seed = alice_seed();
        let user_id = derive_user_id(&seed);
        let token =
            mint_jazz_self_signed_token(&seed, DEVICE_ACCOUNT_ISSUER, "my-app", 3600).unwrap();
        let verified = verify_jazz_self_signed_proof(&token, "my-app").unwrap();
        assert_eq!(verified.user_id, user_id.to_string());
        assert_eq!(verified.issuer, DEVICE_ACCOUNT_ISSUER);
    }

    #[test]
    fn reject_wrong_audience() {
        let token =
            mint_jazz_self_signed_token(&alice_seed(), DEVICE_ACCOUNT_ISSUER, "app-a", 3600)
                .unwrap();
        let result = verify_jazz_self_signed_proof(&token, "app-b");
        assert!(result.is_err());
    }

    #[test]
    fn reject_excessive_ttl() {
        let token =
            mint_jazz_self_signed_token(&alice_seed(), DEVICE_ACCOUNT_ISSUER, "my-app", 3600)
                .unwrap();
        let result = verify_jazz_self_signed_proof_with_max_ttl(&token, "my-app", 1800);
        assert!(result.is_err());
    }

    #[test]
    fn reject_token_with_extra_claims() {
        // Manually build a token with an injected "role" claim
        let seed = alice_seed();
        let signing_key = derive_signing_key(&seed, SIGN_DOMAIN);
        let verifying_key = signing_key.verifying_key();
        let user_id = user_id_from_public_key(verifying_key.as_bytes());
        let pub_key_b64 = URL_SAFE_NO_PAD.encode(verifying_key.as_bytes());

        let header = serde_json::json!({"alg": "EdDSA", "typ": "JWT"});
        let header_b64 = URL_SAFE_NO_PAD.encode(header.to_string().as_bytes());

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let claims = serde_json::json!({
            "iss": DEVICE_ACCOUNT_ISSUER,
            "sub": user_id.to_string(),
            "aud": "my-app",
            "jazz_pub_key": pub_key_b64,
            "iat": now,
            "exp": now + 3600,
            "role": "admin",
        });
        let claims_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());

        let signing_input = format!("{}.{}", header_b64, claims_b64);
        let signature = signing_key.sign(signing_input.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(signature.to_bytes());
        let token = format!("{}.{}", signing_input, sig_b64);

        let result = verify_jazz_self_signed_proof(&token, "my-app");
        assert!(
            result.is_err(),
            "token with extra 'role' claim must be rejected"
        );
        assert!(
            result.unwrap_err().contains("unknown field"),
            "error should mention unknown field"
        );
    }

    #[test]
    fn different_seeds_produce_different_tokens() {
        let t1 =
            mint_jazz_self_signed_token(&alice_seed(), DEVICE_ACCOUNT_ISSUER, "app", 3600).unwrap();
        let t2 =
            mint_jazz_self_signed_token(&bob_seed(), DEVICE_ACCOUNT_ISSUER, "app", 3600).unwrap();
        let v1 = verify_jazz_self_signed_proof(&t1, "app").unwrap();
        let v2 = verify_jazz_self_signed_proof(&t2, "app").unwrap();
        assert_ne!(v1.user_id, v2.user_id);
    }

    #[test]
    fn mint_and_verify_roundtrip_has_no_auth_mode_claim() {
        let seed = [1u8; 32];
        let token = mint_jazz_self_signed_token_at(
            &seed,
            DEVICE_ACCOUNT_ISSUER,
            "test-app",
            3600,
            1_000_000,
        )
        .unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        let claims_bytes = URL_SAFE_NO_PAD.decode(parts[1]).unwrap();
        let claims_json: serde_json::Value = serde_json::from_slice(&claims_bytes).unwrap();
        assert!(
            claims_json.get("auth_mode").is_none(),
            "auth_mode must not appear in signed payload: {claims_json}"
        );

        let verified = verify_jazz_self_signed_proof_at(&token, "test-app", 1_000_100).unwrap();
        assert!(!verified.user_id.is_empty());
    }

    #[test]
    fn mint_and_verify_anonymous_roundtrip() {
        let seed = [42u8; 32];
        let token =
            mint_jazz_self_signed_token_at(&seed, ANONYMOUS_ISSUER, "test-app", 3600, 1_000_000)
                .unwrap();
        let verified = verify_jazz_self_signed_proof_at(&token, "test-app", 1_000_050).unwrap();
        assert_eq!(verified.issuer, ANONYMOUS_ISSUER);
        assert!(!verified.user_id.is_empty());
    }

    #[test]
    fn verify_rejects_unknown_issuer() {
        let seed = [42u8; 32];
        let token = mint_jazz_self_signed_token_at(
            &seed,
            "urn:jazz:not-a-real-issuer",
            "test-app",
            3600,
            1_000_000,
        )
        .unwrap();
        let err = verify_jazz_self_signed_proof_at(&token, "test-app", 1_000_050)
            .expect_err("unknown issuer must be rejected");
        assert!(err.contains("issuer"), "expected issuer error, got {err}");
    }

    #[test]
    fn client_runtime_author_proof_is_exact_and_fail_closed() {
        // This is deliberately an internal receipt: malformed signed proofs
        // are rejected before a database exists, so only the verifier boundary
        // can demonstrate that raw open configuration cannot select an author.
        const APP_ID: &str = "proof-app";
        const NOW: u64 = 1_000_100;

        for (issuer, seed) in [
            (DEVICE_ACCOUNT_ISSUER, alice_seed()),
            (ANONYMOUS_ISSUER, bob_seed()),
        ] {
            let token =
                mint_jazz_self_signed_token_at(&seed, issuer, APP_ID, 60, 1_000_050).unwrap();
            let verified = verify_jazz_self_signed_proof_at(&token, APP_ID, NOW).unwrap();
            let claimed = AuthorSubject::reserved(issuer, &verified.user_id)
                .unwrap()
                .canonical()
                .to_owned();
            assert_eq!(
                verify_client_runtime_author_at(&token, APP_ID, &claimed, NOW)
                    .unwrap()
                    .canonical(),
                claimed,
                "{issuer} derives only its signed subject"
            );
            assert!(
                verify_client_runtime_author_at(
                    &token,
                    APP_ID,
                    r#"["urn:jazz:local-first","different-subject"]"#,
                    NOW,
                )
                .is_err(),
                "the extra claimed author must be exact"
            );
        }

        let token = mint_jazz_self_signed_token_at(
            &alice_seed(),
            DEVICE_ACCOUNT_ISSUER,
            APP_ID,
            60,
            1_000_050,
        )
        .unwrap();
        let verified = verify_jazz_self_signed_proof_at(&token, APP_ID, NOW).unwrap();
        let claimed = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &verified.user_id)
            .unwrap()
            .canonical()
            .to_owned();
        assert!(
            verify_client_runtime_author_at(&flip_signature_bit(&token), APP_ID, &claimed, NOW)
                .is_err(),
            "a same-length, valid-base64 signature bit flip must fail strict Ed25519 verification"
        );
        assert!(
            verify_client_runtime_author_at(&token, "other-app", &claimed, NOW).is_err(),
            "wrong audience must fail"
        );

        let expired = mint_jazz_self_signed_token_at(
            &alice_seed(),
            DEVICE_ACCOUNT_ISSUER,
            APP_ID,
            1,
            1_000_000,
        )
        .unwrap();
        assert!(
            verify_client_runtime_author_at(&expired, APP_ID, &claimed, NOW).is_err(),
            "expired proof must fail"
        );

        let parts: Vec<&str> = token.split('.').collect();
        let mut claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts[1]).unwrap()).unwrap();
        claims["sub"] = serde_json::Value::String("not-the-public-key-subject".to_owned());
        let header_b64 = parts[0];
        let claims_b64 = URL_SAFE_NO_PAD.encode(claims.to_string().as_bytes());
        let signing_input = format!("{header_b64}.{claims_b64}");
        let signature =
            derive_signing_key(&alice_seed(), SIGN_DOMAIN).sign(signing_input.as_bytes());
        let mismatched_sub = format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        );
        let error = verify_client_runtime_author_at(&mismatched_sub, APP_ID, &claimed, NOW)
            .expect_err("a signed token with a mismatched sub must fail");
        assert!(error.contains("sub mismatch"), "unexpected error: {error}");
    }

    /// A backend admits a composite sign-in token only against the account's
    /// published key: without one it is an unknown key, never Ed25519, and
    /// another account's key proves nothing.
    #[test]
    fn a_composite_author_proof_needs_the_published_key() {
        const APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
        const NOW: u64 = 1_000_100;
        let token = mint_jazz_composite_token_at(&alice_seed(), APP, 60, 1_000_050).unwrap();
        let subject = derive_user_id(&alice_seed()).to_string();
        let claimed = AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &subject)
            .unwrap()
            .with_account(crate::account_registry::device_account_id(
                Uuid::parse_str(APP).unwrap(),
                &subject,
            ))
            .canonical()
            .to_owned();
        let key = derive_composite_public_key(&alice_seed());
        let verify = |key: Option<&[u8]>| {
            verify_client_runtime_author_founded_with_key_until_at(
                &token,
                None,
                &claimed,
                &SelfSignedCheck::at(APP, NOW).with_key(key),
            )
        };
        assert_eq!(verify(Some(&key)).unwrap().0.canonical(), claimed);
        assert!(verify(None).unwrap_err().contains("unknown key"));
        assert!(verify(Some(&derive_composite_public_key(&bob_seed()))).is_err());
        assert!(
            verify_client_runtime_author_founded_until_at(&token, APP, None, &claimed, NOW)
                .is_err()
        );
    }

    /// A browser signs for its endpoint and founds its account under the app
    /// id its backend told it: the account the author names derives from the
    /// founding namespace, never from the audience, and the proof is still
    /// checked against the audience.
    #[test]
    fn a_founded_author_derives_its_account_from_the_founding_namespace() {
        const ENDPOINT: &str = "https://app.example.com/jazz";
        const APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
        const NOW: u64 = 1_000_100;
        let token = mint_jazz_self_signed_token_at(
            &alice_seed(),
            DEVICE_ACCOUNT_ISSUER,
            ENDPOINT,
            60,
            1_000_050,
        )
        .unwrap();
        let subject = verify_jazz_self_signed_proof_at(&token, ENDPOINT, NOW)
            .unwrap()
            .user_id;
        let author = |namespace: &str| {
            let app = crate::app_id::AppId::from_string(namespace)
                .unwrap_or_else(|_| crate::app_id::AppId::from_name(namespace));
            AuthorSubject::reserved(DEVICE_ACCOUNT_ISSUER, &subject)
                .unwrap()
                .with_account(crate::account_registry::device_account_id(
                    *app.uuid(),
                    &subject,
                ))
                .canonical()
                .to_owned()
        };
        let founded = author(APP);
        let endpoint_founded = author(ENDPOINT);

        let (verified, _) = verify_client_runtime_author_founded_until_at(
            &token,
            ENDPOINT,
            Some(APP),
            &founded,
            NOW,
        )
        .unwrap();
        assert_eq!(verified.canonical(), founded);
        assert!(
            verify_client_runtime_author_founded_until_at(
                &token,
                ENDPOINT,
                Some(APP),
                &endpoint_founded,
                NOW,
            )
            .is_err(),
            "an account founded under the endpoint is not the one founded under the app id"
        );
        assert!(
            verify_client_runtime_author_founded_until_at(&token, APP, Some(APP), &founded, NOW)
                .is_err(),
            "the proof is still checked against its own audience"
        );
        assert!(
            verify_client_runtime_author_founded_until_at(
                &token,
                ENDPOINT,
                Some(" "),
                &founded,
                NOW
            )
            .is_err(),
            "an empty founding namespace is refused"
        );
        // Without one, the account derives from the audience, as before.
        assert_eq!(
            verify_client_runtime_author_founded_until_at(
                &token,
                ENDPOINT,
                None,
                &endpoint_founded,
                NOW,
            )
            .unwrap()
            .0
            .canonical(),
            endpoint_founded
        );
    }

    const GUARD_APP: &str = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
    const GUARD_NOW: u64 = 1_800_000_000;

    /// A composite JWT with this header and these claims, validly signed by
    /// `seed`'s composite key: only the field under test is wrong.
    fn composite_jwt(
        seed: &[u8; 32],
        header: serde_json::Value,
        claims: serde_json::Value,
    ) -> String {
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let signature = CompositeSigningKey::derive(seed)
            .sign(COMPOSITE_TOKEN_CONTEXT, input.as_bytes())
            .unwrap();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature))
    }

    fn good_header() -> serde_json::Value {
        serde_json::json!({
            "alg": COMPOSITE_TOKEN_ALG,
            "typ": "JWT",
            "jazz_mech": DEVICE_ACCOUNT_KEY_MECHANISM,
            "jazz_mech_v": DEVICE_ACCOUNT_KEY_VERSION,
        })
    }

    fn good_claims(seed: &[u8; 32]) -> serde_json::Value {
        serde_json::json!({
            "iss": DEVICE_ACCOUNT_ISSUER,
            "sub": derive_user_id(seed).to_string(),
            "aud": GUARD_APP,
            "iat": GUARD_NOW - 10,
            "exp": GUARD_NOW + 50,
        })
    }

    fn verify_with_alice_key(token: &str, audience: &str) -> Result<VerifiedSelfSigned, String> {
        let key = derive_composite_public_key(&alice_seed());
        verify_self_signed_proof_with_key_at(
            token,
            &SelfSignedCheck::at(audience, GUARD_NOW).with_key(Some(&key)),
        )
    }

    /// Every claim and header check of a composite token refuses on its own:
    /// each case is signed by the right key and differs from a token that
    /// verifies in one field only.
    #[test]
    fn each_composite_token_check_refuses_on_its_own() {
        let alice = alice_seed();
        let ok = composite_jwt(&alice, good_header(), good_claims(&alice));
        let verified = verify_with_alice_key(&ok, GUARD_APP).unwrap();
        assert_eq!(verified.user_id, derive_user_id(&alice).to_string());
        assert_eq!(verified.mechanism, SignInMechanism::Composite);

        let with_claim = |field: &str, value: serde_json::Value| {
            let mut claims = good_claims(&alice);
            claims[field] = value;
            composite_jwt(&alice, good_header(), claims)
        };
        let with_header = |field: &str, value: serde_json::Value| {
            let mut header = good_header();
            header[field] = value;
            composite_jwt(&alice, header, good_claims(&alice))
        };
        let refused = |name: &str, token: String, audience: &str, words: &str| {
            let error = verify_with_alice_key(&token, audience)
                .map(|v| v.user_id)
                .expect_err(name);
            assert!(error.contains(words), "{name}: {error}");
        };

        // Audience: a token for this app, checked for another.
        refused(
            "audience",
            ok.clone(),
            "0b9a5c1e-3f0e-4e6c-8a37-2d1f5b7c9e01",
            "audience mismatch",
        );
        // sub: alice's key signs a token naming bob.
        refused(
            "sub vs key",
            with_claim(
                "sub",
                serde_json::json!(derive_user_id(&bob_seed()).to_string()),
            ),
            GUARD_APP,
            "sub mismatch",
        );
        // iss: not a device account.
        refused(
            "iss",
            with_claim("iss", serde_json::json!("urn:jazz:anonymous")),
            GUARD_APP,
            "invalid issuer",
        );
        // Times.
        refused(
            "iat in the future",
            with_claim("iat", serde_json::json!(GUARD_NOW + 61)),
            GUARD_APP,
            "issued in the future",
        );
        refused(
            "expired",
            with_claim("exp", serde_json::json!(GUARD_NOW)),
            GUARD_APP,
            "expired",
        );
        refused(
            "ttl over the cap",
            with_claim(
                "exp",
                serde_json::json!(GUARD_NOW - 10 + DEFAULT_MAX_TTL_SECONDS + 1),
            ),
            GUARD_APP,
            "exceeds max",
        );
        // Header: another version of the mechanism.
        refused(
            "jazz_mech_v",
            with_header(
                "jazz_mech_v",
                serde_json::json!(DEVICE_ACCOUNT_KEY_VERSION + 1),
            ),
            GUARD_APP,
            "unsupported composite token",
        );
    }

    fn publish_with_key(
        seed: &[u8; 32],
        audience: &str,
        issued_at: u64,
    ) -> DeviceAccountKeyPublish {
        sign_device_account_key_publish(seed, audience, issued_at).unwrap()
    }

    /// The publish is fresh to within 600 s either side, for this app only.
    #[test]
    fn a_publish_is_fresh_and_for_this_app() {
        let app = Uuid::parse_str(GUARD_APP).unwrap();
        let alice = alice_seed();
        for issued_at in [GUARD_NOW - 600, GUARD_NOW, GUARD_NOW + 600] {
            let publish = publish_with_key(&alice, GUARD_APP, issued_at);
            assert_eq!(
                verify_device_account_key_publish_at(&publish, app, GUARD_NOW)
                    .unwrap()
                    .subject,
                derive_user_id(&alice).to_string(),
                "issued at {issued_at}"
            );
        }
        for issued_at in [GUARD_NOW - 601, GUARD_NOW + 601] {
            let publish = publish_with_key(&alice, GUARD_APP, issued_at);
            assert_eq!(
                verify_device_account_key_publish_at(&publish, app, GUARD_NOW),
                Err(DeviceAccountKeyPublishError::Stale),
                "issued at {issued_at}"
            );
        }
        let other_app = Uuid::parse_str("0b9a5c1e-3f0e-4e6c-8a37-2d1f5b7c9e01").unwrap();
        let publish = publish_with_key(&alice, GUARD_APP, GUARD_NOW);
        assert_eq!(
            verify_device_account_key_publish_at(&publish, other_app, GUARD_NOW),
            Err(DeviceAccountKeyPublishError::WrongAudience)
        );
    }

    /// Without the publish signature check, anyone could publish their own
    /// ML-DSA-65 key beside a victim's Ed25519 key: the key's Ed25519 half
    /// alone names the subject. Each case keeps alice's Ed25519 half.
    #[test]
    fn a_publish_needs_both_halves_to_sign_it() {
        let app = Uuid::parse_str(GUARD_APP).unwrap();
        let alice = alice_seed();
        let honest = publish_with_key(&alice, GUARD_APP, GUARD_NOW);
        let alice_key = URL_SAFE_NO_PAD.decode(&honest.public_key).unwrap();

        // Mallory's ML-DSA-65 half beside alice's Ed25519 half, under alice's signature.
        let mallory_key = derive_composite_public_key(&bob_seed());
        let mut spliced = mallory_key[..ML_DSA_PUBLIC_KEY_BYTES].to_vec();
        spliced.extend_from_slice(&alice_key[ML_DSA_PUBLIC_KEY_BYTES..]);
        let swapped_key = DeviceAccountKeyPublish {
            public_key: URL_SAFE_NO_PAD.encode(&spliced),
            ..honest.clone()
        };
        // The same spliced key, signed by mallory's whole composite key.
        let mallory = CompositeSigningKey::derive(&bob_seed());
        let input = device_account_publish_signing_input(
            GUARD_APP,
            GUARD_NOW,
            DEVICE_ACCOUNT_KEY_MECHANISM,
            &swapped_key.public_key,
            &derive_user_id(&alice).to_string(),
            DEVICE_ACCOUNT_KEY_VERSION,
        );
        let signed_by_mallory = DeviceAccountKeyPublish {
            signature: URL_SAFE_NO_PAD.encode(
                mallory
                    .sign(DEVICE_ACCOUNT_PUBLISH_CONTEXT, input.as_bytes())
                    .unwrap(),
            ),
            ..swapped_key.clone()
        };
        // An honest publish's signature with one byte flipped in each half.
        let flipped = |at: usize| {
            let mut signature = URL_SAFE_NO_PAD.decode(&honest.signature).unwrap();
            signature[at] ^= 1;
            DeviceAccountKeyPublish {
                signature: URL_SAFE_NO_PAD.encode(signature),
                ..honest.clone()
            }
        };
        for (name, publish) in [
            ("spliced key, alice's signature", swapped_key),
            ("spliced key, mallory's signature", signed_by_mallory),
            ("ML-DSA half flipped", flipped(0)),
            ("Ed25519 half flipped", flipped(ML_DSA_SIGNATURE_BYTES)),
        ] {
            assert_eq!(
                verify_device_account_key_publish_at(&publish, app, GUARD_NOW),
                Err(DeviceAccountKeyPublishError::InvalidSignature),
                "{name}"
            );
        }
        assert!(verify_device_account_key_publish_at(&honest, app, GUARD_NOW).is_ok());
    }

    /// The Ed25519 half is checked with `verify_strict`: a small-order
    /// ("weak") public key with the identity point as R and S = 0 passes
    /// cofactorless `verify` for every message, and must not count. The
    /// ML-DSA-65 half here is valid, so only the Ed25519 check can refuse it.
    #[test]
    fn a_weak_ed25519_half_is_refused() {
        use ed25519_dalek::Verifier;
        let message = b"any message at all";
        let representative = composite_representative(COMPOSITE_TOKEN_CONTEXT, message).unwrap();
        let alice = CompositeSigningKey::derive(&alice_seed());
        let ml_signature = alice
            .ml
            .expanded_key()
            .sign_deterministic(&representative, COMPOSITE_LABEL)
            .unwrap()
            .encode();
        // The identity point: a small-order Ed25519 public key.
        let mut weak_public = [0u8; 32];
        weak_public[0] = 1;
        // R = the identity point, S = 0.
        let mut weak_signature = [0u8; 64];
        weak_signature[0] = 1;
        let weak = VerifyingKey::from_bytes(&weak_public).unwrap();
        let signature = ed25519_dalek::Signature::from_bytes(&weak_signature);
        assert!(
            weak.verify(&representative, &signature).is_ok(),
            "cofactorless verify accepts it"
        );
        assert!(weak.verify_strict(&representative, &signature).is_err());

        let mut public_key = alice.public_key()[..ML_DSA_PUBLIC_KEY_BYTES].to_vec();
        public_key.extend_from_slice(&weak_public);
        let mut composite = ml_signature.to_vec();
        composite.extend_from_slice(&weak_signature);
        assert!(!verify_composite_signature(
            &public_key,
            COMPOSITE_TOKEN_CONTEXT,
            message,
            &composite
        ));
    }
}
