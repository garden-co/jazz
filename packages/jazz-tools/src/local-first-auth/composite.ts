import { ed25519 } from "@noble/curves/ed25519.js";
import { sha512 } from "@noble/hashes/sha2.js";
import { ml_dsa65 } from "@noble/post-quantum/ml-dsa.js";
import { base64urlDecode, base64urlEncode, fromUtf8, utf8 } from "./encoding.js";
import { parseSecret } from "./secret.js";
import {
  LOCAL_FIRST_ISSUER,
  LocalFirstTokenError,
  challengeMessage,
  ed25519KeyOf,
  normalizeAudience,
  subjectOf,
  type LocalFirstIdentity,
} from "./identity.js";

/**
 * The post-quantum sign-in mechanism: ML-DSA-65 and Ed25519 together. A
 * signature is valid only if both halves verify.
 */
export const COMPOSITE_MECHANISM = "jazz.sign.mldsa65-ed25519";
export const COMPOSITE_MECHANISM_VERSION = 1;
/** How a backend names the mechanism when it forwards a proof to the core. */
export const COMPOSITE_PROOF_MECHANISM = `${COMPOSITE_MECHANISM}/${COMPOSITE_MECHANISM_VERSION}`;
/** The JWT `alg` of a composite sign-in token. */
export const COMPOSITE_TOKEN_ALG = "ML-DSA-65-Ed25519";

const ML_SEED_DOMAIN = "jazz-auth-pq-sign-v1";
const LABEL = "COMPSIG-MLDSA65-Ed25519-SHA512";
const PREFIX = "CompositeAlgorithmSignatures2025";
const TOKEN_CONTEXT = "jazz-local-first-token-v1";
const PUBLISH_CONTEXT = "jazz-local-first-publish-v1";
const CHALLENGE_CONTEXT = "jazz-local-first-challenge-v1";

const ML_PUBLIC_BYTES = 1952;
const ML_SIGNATURE_BYTES = 3309;
export const COMPOSITE_PUBLIC_KEY_BYTES = ML_PUBLIC_BYTES + 32;
export const COMPOSITE_SIGNATURE_BYTES = ML_SIGNATURE_BYTES + 64;

const DEFAULT_TTL_SECONDS = 3600;
const MAX_CLOCK_SKEW_SECONDS = 60;

function concat(parts: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((total, part) => total + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

interface CompositeKeyPair {
  publicKey: Uint8Array;
  mlSecretKey: Uint8Array;
  edSecretKey: Uint8Array;
}

/** The 32-byte ML-DSA-65 key generation seed a secret derives. */
export function mlDsaSeedOf(secret: string): Uint8Array {
  return sha512(concat([utf8(ML_SEED_DOMAIN), parseSecret(secret)])).slice(0, 32);
}

function keyPairOf(secret: string): CompositeKeyPair {
  const ml = ml_dsa65.keygen(mlDsaSeedOf(secret));
  const edSecretKey = ed25519KeyOf(secret);
  return {
    publicKey: concat([ml.publicKey, ed25519.getPublicKey(edSecretKey)]),
    mlSecretKey: ml.secretKey,
    edSecretKey,
  };
}

/** ML-DSA-65 ‖ Ed25519 (1,984 bytes). */
export function compositePublicKeyOf(secret: string): Uint8Array {
  return keyPairOf(secret).publicKey;
}

function representative(context: Uint8Array, message: Uint8Array): Uint8Array {
  if (context.length > 255) throw new TypeError("context must be at most 255 bytes");
  return concat([
    utf8(PREFIX),
    utf8(LABEL),
    Uint8Array.of(context.length),
    context,
    sha512(message),
  ]);
}

function sign(key: CompositeKeyPair, context: Uint8Array, message: Uint8Array): Uint8Array {
  const framed = representative(context, message);
  const mlSignature = ml_dsa65.sign(framed, key.mlSecretKey, {
    context: utf8(LABEL),
    extraEntropy: false,
  });
  return concat([mlSignature, ed25519.sign(framed, key.edSecretKey)]);
}

function isSmallOrder(bytes: Uint8Array): boolean {
  try {
    return ed25519.Point.fromBytes(bytes).isSmallOrder();
  } catch {
    return true;
  }
}

/** Both halves must verify; anything malformed is false. */
export function verifyComposite(
  publicKey: Uint8Array,
  context: Uint8Array,
  message: Uint8Array,
  signature: Uint8Array,
): boolean {
  if (
    publicKey.length !== COMPOSITE_PUBLIC_KEY_BYTES ||
    signature.length !== COMPOSITE_SIGNATURE_BYTES ||
    context.length > 255
  ) {
    return false;
  }
  const edPublic = publicKey.subarray(ML_PUBLIC_BYTES);
  const edSignature = signature.subarray(ML_SIGNATURE_BYTES);
  // Like ed25519-dalek's verify_strict: no small-order key or R, no ZIP-215 leniency.
  if (isSmallOrder(edPublic) || isSmallOrder(edSignature.subarray(0, 32))) return false;
  const framed = representative(context, message);
  try {
    return (
      ed25519.verify(edSignature, framed, edPublic, { zip215: false }) &&
      ml_dsa65.verify(
        signature.subarray(0, ML_SIGNATURE_BYTES),
        framed,
        publicKey.subarray(0, ML_PUBLIC_BYTES),
        { context: utf8(LABEL) },
      )
    );
  } catch {
    return false;
  }
}

/** The subject a composite public key stands for: the one its Ed25519 half derives. */
export function subjectOfCompositeKey(publicKey: Uint8Array): string {
  if (publicKey.length !== COMPOSITE_PUBLIC_KEY_BYTES) {
    throw new LocalFirstTokenError("composite public key must be 1984 bytes");
  }
  return subjectOf(publicKey.subarray(ML_PUBLIC_BYTES));
}

export interface SignCompositeTokenOptions {
  /** Who the token is for; normalized like every local-first audience. */
  audience: string;
  /** Lifetime in seconds, a positive integer. Defaults to 3600. */
  ttlSeconds?: number;
  /** Override the clock, in Unix seconds. */
  now?: number;
}

const COMPOSITE_HEADER = {
  alg: COMPOSITE_TOKEN_ALG,
  typ: "JWT",
  jazz_mech: COMPOSITE_MECHANISM,
  jazz_mech_v: COMPOSITE_MECHANISM_VERSION,
};

/**
 * A composite sign-in token: a JWT `{ iss, sub, aud, iat, exp }` signed with
 * the secret's composite key. It carries no key; verifiers look up the key
 * the account published.
 */
export function signCompositeToken(secret: string, options: SignCompositeTokenOptions): string {
  const aud = normalizeAudience(options.audience);
  const ttl = options.ttlSeconds ?? DEFAULT_TTL_SECONDS;
  if (!Number.isSafeInteger(ttl) || ttl <= 0) {
    throw new LocalFirstTokenError("ttlSeconds must be a positive integer");
  }
  const iat = options.now ?? Math.floor(Date.now() / 1000);
  if (!Number.isSafeInteger(iat) || iat < 0) {
    throw new LocalFirstTokenError("now must be a non-negative integer");
  }
  const key = keyPairOf(secret);
  const header = base64urlEncode(utf8(JSON.stringify(COMPOSITE_HEADER)));
  const claims = base64urlEncode(
    utf8(
      JSON.stringify({
        iss: LOCAL_FIRST_ISSUER,
        sub: subjectOfCompositeKey(key.publicKey),
        aud,
        iat,
        exp: iat + ttl,
      }),
    ),
  );
  const signature = sign(key, utf8(TOKEN_CONTEXT), utf8(`${header}.${claims}`));
  return `${header}.${claims}.${base64urlEncode(signature)}`;
}

function decodeJson(part: string, what: string): Record<string, unknown> {
  let value: unknown;
  try {
    value = JSON.parse(fromUtf8(base64urlDecode(part)));
  } catch {
    throw new LocalFirstTokenError(`invalid token ${what}`);
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new LocalFirstTokenError(`invalid token ${what}`);
  }
  return value as Record<string, unknown>;
}

/** The mechanism a local-first token's header names: `"ed25519"` or the composite tag. */
export function tokenMechanism(token: string): "ed25519" | typeof COMPOSITE_PROOF_MECHANISM | null {
  try {
    const header = decodeJson(token.split(".")[0] ?? "", "header");
    if (header.alg === "EdDSA" && header.jazz_mech === undefined) return "ed25519";
    if (
      header.alg === COMPOSITE_TOKEN_ALG &&
      header.jazz_mech === COMPOSITE_MECHANISM &&
      header.jazz_mech_v === COMPOSITE_MECHANISM_VERSION
    ) {
      return COMPOSITE_PROOF_MECHANISM;
    }
  } catch {
    // Not a token header.
  }
  return null;
}

/** The unverified `sub` of a token, to look up its published key. */
export function unverifiedSubject(token: string): string | null {
  try {
    const sub = decodeJson(token.split(".")[1] ?? "", "claims").sub;
    return typeof sub === "string" ? sub : null;
  } catch {
    return null;
  }
}

export interface VerifyCompositeTokenOptions {
  /** The audience this verifier accepts. */
  audience: string;
  /** The longest lifetime (`exp - iat`) accepted. Defaults to 3600. */
  maxTtlSeconds?: number;
  /** Override the clock, in Unix seconds. */
  now?: number;
}

const CLAIMS = new Set(["iss", "sub", "aud", "iat", "exp"]);
const HEADER_FIELDS = new Set(["alg", "typ", "jazz_mech", "jazz_mech_v"]);

/**
 * Verify a composite sign-in token against the key its account published
 * (null: refused as `unknown key`). The key's Ed25519 half must derive `sub`.
 */
export function verifyCompositeToken(
  token: string,
  publishedKey: Uint8Array | null,
  options: VerifyCompositeTokenOptions,
): LocalFirstIdentity {
  const expectedAudience = normalizeAudience(options.audience);
  if (typeof token !== "string") throw new LocalFirstTokenError("token must be a string");
  const parts = token.split(".");
  if (parts.length !== 3) throw new LocalFirstTokenError("invalid token: expected 3 parts");
  const [headerPart, claimsPart, signaturePart] = parts as [string, string, string];

  const header = decodeJson(headerPart, "header");
  for (const name of Object.keys(header)) {
    if (!HEADER_FIELDS.has(name)) throw new LocalFirstTokenError(`unknown header field ${name}`);
  }
  if (tokenMechanism(token) !== COMPOSITE_PROOF_MECHANISM) {
    throw new LocalFirstTokenError("unsupported mechanism");
  }
  const claims = decodeJson(claimsPart, "claims");
  for (const name of Object.keys(claims)) {
    if (!CLAIMS.has(name)) throw new LocalFirstTokenError(`unknown claim ${name}`);
  }
  if (claims.iss !== LOCAL_FIRST_ISSUER) throw new LocalFirstTokenError("invalid issuer");
  if (typeof claims.aud !== "string" || claims.aud !== expectedAudience)
    throw new LocalFirstTokenError("audience mismatch");
  if (!publishedKey) throw new LocalFirstTokenError("unknown key");
  if (publishedKey.length !== COMPOSITE_PUBLIC_KEY_BYTES) {
    throw new LocalFirstTokenError("unknown key");
  }
  const subject = subjectOfCompositeKey(publishedKey);
  if (claims.sub !== subject) throw new LocalFirstTokenError("subject does not match key");

  let signature: Uint8Array;
  try {
    signature = base64urlDecode(signaturePart);
  } catch {
    throw new LocalFirstTokenError("invalid signature encoding");
  }
  if (
    !verifyComposite(
      publishedKey,
      utf8(TOKEN_CONTEXT),
      utf8(`${headerPart}.${claimsPart}`),
      signature,
    )
  ) {
    throw new LocalFirstTokenError("signature verification failed");
  }

  const { iat, exp } = claims;
  if (!Number.isSafeInteger(iat) || !Number.isSafeInteger(exp) || (iat as number) < 0) {
    throw new LocalFirstTokenError("missing iat or exp");
  }
  const now = options.now ?? Math.floor(Date.now() / 1000);
  if ((iat as number) > now + MAX_CLOCK_SKEW_SECONDS) {
    throw new LocalFirstTokenError("token issued in the future");
  }
  if ((exp as number) <= now) throw new LocalFirstTokenError("token expired");
  if (
    Math.max(0, (exp as number) - (iat as number)) > (options.maxTtlSeconds ?? DEFAULT_TTL_SECONDS)
  ) {
    throw new LocalFirstTokenError("token lifetime too long");
  }
  return {
    issuer: LOCAL_FIRST_ISSUER,
    subject,
    publicKey: publishedKey.slice(ML_PUBLIC_BYTES),
  };
}

/** The body a client posts to publish its composite key. */
export interface DeviceAccountKeyPublication {
  mechanism: typeof COMPOSITE_MECHANISM;
  version: typeof COMPOSITE_MECHANISM_VERSION;
  /** base64url, 1,984 bytes. */
  publicKey: string;
  /** The app ID. */
  audience: string;
  /** Unix seconds. */
  issuedAt: number;
  /** base64url composite signature over the statement. */
  signature: string;
}

function publicationStatement(fields: {
  audience: string;
  issuedAt: number;
  publicKey: string;
  subject: string;
}): Uint8Array {
  // Canonical JSON: keys sorted, no spaces.
  return utf8(
    JSON.stringify({
      audience: fields.audience,
      issuedAt: fields.issuedAt,
      mechanism: COMPOSITE_MECHANISM,
      publicKey: fields.publicKey,
      subject: fields.subject,
      version: COMPOSITE_MECHANISM_VERSION,
    }),
  );
}

/** The publish body for `secret`'s composite key; `audience` is the app ID. */
export function signKeyPublication(
  secret: string,
  options: { audience: string; now?: number },
): DeviceAccountKeyPublication {
  const issuedAt = options.now ?? Math.floor(Date.now() / 1000);
  const key = keyPairOf(secret);
  const publicKey = base64urlEncode(key.publicKey);
  const statement = publicationStatement({
    audience: options.audience,
    issuedAt,
    publicKey,
    subject: subjectOfCompositeKey(key.publicKey),
  });
  return {
    mechanism: COMPOSITE_MECHANISM,
    version: COMPOSITE_MECHANISM_VERSION,
    publicKey,
    audience: options.audience,
    issuedAt,
    signature: base64urlEncode(sign(key, utf8(PUBLISH_CONTEXT), statement)),
  };
}

/**
 * Whether a publish body's signature is valid. The core is the authority
 * that checks publishes; this exists for tests and tools.
 */
export function verifyKeyPublication(body: DeviceAccountKeyPublication): boolean {
  try {
    const publicKey = base64urlDecode(body.publicKey);
    const statement = publicationStatement({
      audience: body.audience,
      issuedAt: body.issuedAt,
      publicKey: body.publicKey,
      subject: subjectOfCompositeKey(publicKey),
    });
    return verifyComposite(
      publicKey,
      utf8(PUBLISH_CONTEXT),
      statement,
      base64urlDecode(body.signature),
    );
  } catch {
    return false;
  }
}

/**
 * Sign a server-issued challenge with the composite key:
 * `<composite public key>.<composite signature>`, both base64url. The same
 * message as {@link signChallenge}'s, under its own context.
 */
export function signCompositeChallenge(secret: string, challenge: string): string {
  const message = challengeMessage(challenge);
  const key = keyPairOf(secret);
  return `${base64urlEncode(key.publicKey)}.${base64urlEncode(sign(key, utf8(CHALLENGE_CONTEXT), message))}`;
}

/** The caller checks the returned key is the account's published one. */
export function verifyCompositeChallenge(
  proof: string,
  challenge: string,
): LocalFirstIdentity & { compositePublicKey: Uint8Array } {
  const message = challengeMessage(challenge);
  if (typeof proof !== "string") throw new LocalFirstTokenError("proof must be a string");
  const parts = proof.split(".");
  if (parts.length !== 2) throw new LocalFirstTokenError("invalid proof: expected 2 parts");
  let publicKey: Uint8Array;
  let signature: Uint8Array;
  try {
    publicKey = base64urlDecode(parts[0]!);
    signature = base64urlDecode(parts[1]!);
  } catch {
    throw new LocalFirstTokenError("invalid key or signature encoding");
  }
  if (!verifyComposite(publicKey, utf8(CHALLENGE_CONTEXT), message, signature)) {
    throw new LocalFirstTokenError("signature verification failed");
  }
  return {
    issuer: LOCAL_FIRST_ISSUER,
    subject: subjectOfCompositeKey(publicKey),
    publicKey: publicKey.slice(ML_PUBLIC_BYTES),
    compositePublicKey: publicKey,
  };
}

/** Whether a challenge proof is the composite kind (by its key's length). */
export function isCompositeChallengeProof(proof: string): boolean {
  const key = typeof proof === "string" ? proof.split(".")[0] : undefined;
  // base64url of 1,984 bytes is 2,646 characters; of 32 bytes, 43.
  return key !== undefined && key.length > 43;
}
