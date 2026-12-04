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
    let founding = match founding.map(str::trim) {
        Some("") => return Err("empty device-account founding namespace".into()),
        Some(founding) => founding,
        None => expected_audience,
    };
    let verified = verify_jazz_self_signed_proof_at(token, expected_audience, now_seconds)?;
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

    // Validate timestamps
    let iat = claims.iat.ok_or("missing iat")?;
    let exp = claims.exp.ok_or("missing exp")?;

    let now = now_seconds;

    // iat must not be in the future (allow 60s clock skew)
    if iat > now + 60 {
        return Err(format!("token issued in the future: iat={iat}, now={now}"));
    }
    // exp must not have passed
    if exp <= now {
        return Err(format!("token expired: exp={exp}, now={now}"));
    }
    // ttl must not exceed max
    let ttl = exp.saturating_sub(iat);
    if ttl > max_ttl_seconds {
        return Err(format!("token ttl {ttl}s exceeds max {max_ttl_seconds}s"));
    }

    Ok(VerifiedSelfSigned {
        user_id: derived_user_id.to_string(),
        public_key_bytes: pub_key_bytes,
        issuer: matched_issuer,
        expires_at: exp,
    })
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
}
