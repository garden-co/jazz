import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import {
  COMPOSITE_MECHANISM,
  COMPOSITE_MECHANISM_VERSION,
  COMPOSITE_PROOF_MECHANISM,
  compositePublicKeyOf,
  mlDsaSeedOf,
  signCompositeChallenge,
  signCompositeToken,
  signKeyPublication,
  tokenMechanism,
  verifyCompositeChallenge,
  verifyCompositeToken,
  verifyKeyPublication,
  type DeviceAccountKeyPublication,
} from "./composite.js";
import { base64urlDecode, base64urlEncode } from "./encoding.js";
import { identityOf, LocalFirstTokenError, signToken, verifyToken } from "./identity.js";

interface VectorCase {
  secret: string;
  mlDsaSeed: string;
  mlDsaPublicKey: string;
  ed25519PublicKey: string;
  compositePublicKey: string;
  subject: string;
  token: string;
  publishSigningInput: string;
  publish: DeviceAccountKeyPublication;
  challengeProof: string;
}

// The vectors Jazz's Rust core pins: both sides must produce every value.
const vectors = JSON.parse(
  readFileSync(
    new URL(
      "../../../../crates/jazz/layers/types/tests/fixtures/local-first-composite-v1.json",
      import.meta.url,
    ),
    "utf8",
  ),
) as {
  mechanism: string;
  version: number;
  proofMechanism: string;
  app: string;
  challenge: string;
  now: number;
  ttl: number;
  cases: VectorCase[];
};

const { app, challenge, now, ttl } = vectors;

describe("composite device-account key (shared vectors)", () => {
  it("names the same mechanism", () => {
    expect(vectors.mechanism).toBe(COMPOSITE_MECHANISM);
    expect(vectors.version).toBe(COMPOSITE_MECHANISM_VERSION);
    expect(vectors.proofMechanism).toBe(COMPOSITE_PROOF_MECHANISM);
  });

  it.each(vectors.cases)("reproduces every value of $subject", (vector) => {
    const key = compositePublicKeyOf(vector.secret);
    expect(base64urlEncode(mlDsaSeedOf(vector.secret))).toBe(vector.mlDsaSeed);
    expect(base64urlEncode(key)).toBe(vector.compositePublicKey);
    expect(base64urlEncode(key.subarray(0, 1952))).toBe(vector.mlDsaPublicKey);
    expect(base64urlEncode(key.subarray(1952))).toBe(vector.ed25519PublicKey);
    // The Ed25519 half is the account's existing key: same subject as today.
    expect(identityOf(vector.secret).subject).toBe(vector.subject);

    expect(signCompositeToken(vector.secret, { audience: app, ttlSeconds: ttl, now })).toBe(
      vector.token,
    );
    expect(signKeyPublication(vector.secret, { audience: app, now })).toEqual(vector.publish);
    expect(signCompositeChallenge(vector.secret, challenge)).toBe(vector.challengeProof);
  });

  it.each(vectors.cases)("verifies the Rust token and publish of $subject", (vector) => {
    const key = base64urlDecode(vector.compositePublicKey);
    expect(verifyCompositeToken(vector.token, key, { audience: app, now }).subject).toBe(
      vector.subject,
    );
    expect(tokenMechanism(vector.token)).toBe(COMPOSITE_PROOF_MECHANISM);
    expect(verifyKeyPublication(vector.publish)).toBe(true);
    expect(verifyKeyPublication({ ...vector.publish, issuedAt: now + 1 })).toBe(false);
    const proven = verifyCompositeChallenge(vector.challengeProof, challenge);
    expect(proven.subject).toBe(vector.subject);
    expect(base64urlEncode(proven.compositePublicKey)).toBe(vector.compositePublicKey);
    expect(() => verifyCompositeChallenge(vector.challengeProof, "another")).toThrow(
      LocalFirstTokenError,
    );
  });
});

describe("composite sign-in token", () => {
  const [first, second] = vectors.cases as [VectorCase, VectorCase];
  const key = base64urlDecode(first.compositePublicKey);
  const [header, claims, signature] = first.token.split(".") as [string, string, string];

  function withSignature(bytes: Uint8Array): string {
    return `${header}.${claims}.${base64urlEncode(bytes)}`;
  }

  it("is refused when either half is broken", () => {
    const bytes = base64urlDecode(signature);
    const mlBroken = bytes.slice();
    mlBroken[100]! ^= 1;
    const edBroken = bytes.slice();
    edBroken[bytes.length - 10]! ^= 1;
    for (const token of [withSignature(mlBroken), withSignature(edBroken)]) {
      expect(() => verifyCompositeToken(token, key, { audience: app, now })).toThrow(
        "signature verification failed",
      );
    }
    // The other account's half in place of this one's: still refused.
    const other = base64urlDecode(second.token.split(".")[2]!);
    const spliced = new Uint8Array([...bytes.subarray(0, 3309), ...other.subarray(3309)]);
    expect(() => verifyCompositeToken(withSignature(spliced), key, { audience: app, now })).toThrow(
      LocalFirstTokenError,
    );
  });

  it("is refused for an account with no published key, or another account's key", () => {
    expect(() => verifyCompositeToken(first.token, null, { audience: app, now })).toThrow(
      "unknown key",
    );
    expect(() =>
      verifyCompositeToken(first.token, base64urlDecode(second.compositePublicKey), {
        audience: app,
        now,
      }),
    ).toThrow("subject does not match key");
  });

  it("is never taken for an Ed25519 token, nor the other way round", () => {
    expect(() => verifyToken(first.token, { audience: app, now })).toThrow("unsupported alg");
    const ed = signToken(first.secret, { audience: app, now });
    expect(tokenMechanism(ed)).toBe("ed25519");
    expect(() => verifyCompositeToken(ed, key, { audience: app, now })).toThrow(
      LocalFirstTokenError,
    );
  });
});
