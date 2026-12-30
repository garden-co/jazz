import { createHash } from "node:crypto";
import { beforeEach, describe, expect, it, vi } from "vitest";
// Written by the code before the base-point window moved into
// `local-first-auth` (488d51b152): never regenerate it from newer code.
import fixture from "./guest-key-fixture.json" with { type: "json" };

const { audience, now, ttlSeconds, challenge, expected } = fixture;
/** The made-up guest the fixture was written for. */
const seed = Buffer.from(Uint8Array.from({ length: 32 }, (_, i) => (i * 7 + 3) & 255)).toString(
  "base64url",
);
const secret = `jazz-auth-v1:${seed}`;

const digest = (value: string | Uint8Array) =>
  `sha256:${createHash("sha256").update(value).digest("hex")}`;

/** What the code under test asks of noble's Ed25519, in order. */
const calls = vi.hoisted(() => [] as string[]);

vi.mock("@noble/curves/ed25519.js", async (importOriginal) => {
  const original = await importOriginal<typeof import("@noble/curves/ed25519.js")>();
  const real = original.ed25519;
  return {
    ...original,
    ed25519: {
      ...real,
      getPublicKey: (...args: Parameters<typeof real.getPublicKey>) => {
        calls.push("getPublicKey");
        return real.getPublicKey(...args);
      },
      sign: (...args: Parameters<typeof real.sign>) => {
        calls.push("sign");
        return real.sign(...args);
      },
      Point: {
        fromBytes: (bytes: Uint8Array) => real.Point.fromBytes(bytes),
        BASE: {
          precompute: (window: number) => {
            calls.push(`precompute(${window})`);
            return real.Point.BASE.precompute(window);
          },
        },
      },
    },
  };
});

beforeEach(() => {
  // A new page: the window is set once per module instance.
  vi.resetModules();
  calls.length = 0;
});

const auth = () => import("../local-first-auth/index.js");
const thin = () => import("../thin/self-signed-token.js");
const mintThin = async () =>
  (await thin()).mintSelfSignedToken("urn:jazz:local-first", {
    secret: seed,
    audience,
    ttlSeconds,
    nowSeconds: BigInt(now),
  });

describe("the small base-point table", () => {
  it.each<[string, () => Promise<unknown>]>([
    ["identityOf", async () => (await auth()).identityOf(secret)],
    ["signToken", async () => (await auth()).signToken(secret, { audience })],
    ["signChallenge", async () => (await auth()).signChallenge(secret, challenge)],
    ["compositePublicKeyOf", async () => (await auth()).compositePublicKeyOf(secret)],
    ["signCompositeToken", async () => (await auth()).signCompositeToken(secret, { audience })],
    ["signCompositeChallenge", async () => (await auth()).signCompositeChallenge(secret, "c")],
    ["signKeyPublication", async () => (await auth()).signKeyPublication(secret, { audience })],
    ["the thin client's token", mintThin],
    [
      "a page's sign-in token",
      async () =>
        (await import("./local-first-token.js")).mintLocalFirstTokenFromSeed(seed, audience, 60),
    ],
  ])("is set before %s derives its first key", async (_name, run) => {
    await run();
    expect(calls[0]).toBe("precompute(4)");
    expect(calls).toContain("getPublicKey");
  });

  it("is set once when a page derives, then signs through both modules", async () => {
    (await auth()).identityOf(secret);
    await mintThin();
    (await auth()).signToken(secret, { audience });
    expect(calls.filter((call) => call.startsWith("precompute"))).toEqual(["precompute(4)"]);
  });

  it("is not set by importing the modules, nor by a process that only verifies", async () => {
    const signer = await auth();
    const token = signer.signToken(secret, { audience, now });
    const proof = signer.signChallenge(secret, challenge);
    const compositeToken = signer.signCompositeToken(secret, { audience, now });
    const compositeProof = signer.signCompositeChallenge(secret, challenge);
    vi.resetModules();
    calls.length = 0;

    const verifier = await auth();
    await thin();
    verifier.verifyToken(token, { audience, now });
    verifier.verifyChallenge(proof, challenge);
    const { compositePublicKey } = verifier.verifyCompositeChallenge(compositeProof, challenge);
    verifier.verifyCompositeToken(compositeToken, compositePublicKey, { audience, now });
    expect(calls).toEqual([]);
  });
});

describe("a guest account from before the small table moved", () => {
  it("keeps its account ID, keys and signatures byte for byte", async () => {
    const jazz = await auth();
    const identity = jazz.identityOf(secret);
    const options = { audience, now, ttlSeconds };
    // Signing is deterministic, the ML-DSA half included, so digests of whole
    // tokens and proofs compare every byte.
    expect({
      subject: identity.subject,
      publicKey: Buffer.from(identity.publicKey).toString("hex"),
      digests: {
        token: digest(jazz.signToken(secret, options)),
        thinToken: digest(await mintThin()),
        challengeProof: digest(jazz.signChallenge(secret, challenge)),
        compositePublicKey: digest(jazz.compositePublicKeyOf(secret)),
        compositeToken: digest(jazz.signCompositeToken(secret, options)),
        compositeChallengeProof: digest(jazz.signCompositeChallenge(secret, challenge)),
        publication: digest(JSON.stringify(jazz.signKeyPublication(secret, { audience, now }))),
      },
    }).toEqual(expected);
  });

  it("opens from the secret its device already stores", async () => {
    const jazz = await auth();
    const stored = new Map([[jazz.secretStorageKey("guest-app"), secret]]);
    const setItem = vi.fn();
    const store = jazz.createSecretStore({
      scope: "guest-app",
      storage: {
        getItem: (key) => stored.get(key) ?? null,
        setItem,
        removeItem: (key) => void stored.delete(key),
      },
    });
    const opened = await store.getOrCreate();
    expect(opened).toBe(secret);
    expect(jazz.identityOf(opened).subject).toBe(expected.subject);
    expect(setItem).not.toHaveBeenCalled();
    expect(stored.size).toBe(1);
  });
});
