import { afterEach, describe, expect, it } from "vitest";
import { generateSecret } from "../local-first-auth/secret.js";
import { identityOf, verifyToken } from "../local-first-auth/identity.js";
import {
  COMPOSITE_PROOF_MECHANISM,
  compositePublicKeyOf,
  tokenMechanism,
  verifyCompositeToken,
  verifyKeyPublication,
  type DeviceAccountKeyPublication,
} from "../local-first-auth/composite.js";
import {
  authorTokenFor,
  forgetPublishedMarks,
  DeviceAccountUpdateRequiredError,
  mintSignInToken,
  publishBeforeSignIn,
} from "./local-first-sign-in.js";
import { verifyLocalFirstToken } from "./local-first-token.js";
import { authFailureReasonOf } from "./auth-state.js";

// Unit level: the client's side of publishing, with the backend's answer
// stubbed. The backend and core's side runs in the createJazz tests.

const APP = "6b0c3f8e-2d9a-4f61-9a57-1c2e3d4f5a6b";
const REGISTRY = `https://app.example/jazz/apps/${APP}/accounts`;

function backend(status: number) {
  const posts: { url: string; body: DeviceAccountKeyPublication }[] = [];
  const fetch = (async (url: string, init: RequestInit) => {
    posts.push({ url, body: JSON.parse(init.body as string) as DeviceAccountKeyPublication });
    return new Response(null, { status });
  }) as unknown as typeof globalThis.fetch;
  return { posts, fetch };
}

const signIn = (secret: string) => mintSignInToken(secret, { audience: APP, ttlSeconds: 3600 });

afterEach(() => forgetPublishedMarks());

describe("publish before sign-in", () => {
  it("publishes once, then signs in with the composite key; its runtime still gets Ed25519", async () => {
    const alice = generateSecret();
    expect(tokenMechanism(signIn(alice))).toBe("ed25519");
    const { posts, fetch } = backend(200);

    await publishBeforeSignIn({
      secret: alice,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch,
    });
    await publishBeforeSignIn({
      secret: alice,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch,
    });

    expect(posts).toHaveLength(1);
    expect(posts[0]!.url).toBe(`${REGISTRY}/device-account-key`);
    expect(verifyKeyPublication(posts[0]!.body)).toBe(true);
    const token = signIn(alice);
    expect(tokenMechanism(token)).toBe(COMPOSITE_PROOF_MECHANISM);
    expect(
      verifyCompositeToken(token, compositePublicKeyOf(alice), { audience: APP }).subject,
    ).toBe(identityOf(alice).subject);
    expect(verifyToken(authorTokenFor(token), { audience: APP }).subject).toBe(
      identityOf(alice).subject,
    );
  });

  it("stays on Ed25519, unmarked, when the backend predates published keys (404)", async () => {
    const bob = generateSecret();
    const { posts, fetch } = backend(404);
    await publishBeforeSignIn({
      secret: bob,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch,
    });
    await publishBeforeSignIn({
      secret: bob,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch,
    });
    expect(tokenMechanism(signIn(bob))).toBe("ed25519");
    // Not asked again in this process.
    expect(posts).toHaveLength(1);
  });

  it("stays on Ed25519 when the backend is unreachable", async () => {
    const carol = generateSecret();
    const fetch = (async () => {
      throw new TypeError("offline");
    }) as unknown as typeof globalThis.fetch;
    await publishBeforeSignIn({
      secret: carol,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch,
    });
    expect(tokenMechanism(signIn(carol))).toBe("ed25519");
  });

  it("reports 'update the app' when the core refuses Ed25519 attestations (426)", async () => {
    const dave = generateSecret();
    const { fetch } = backend(426);
    await expect(
      publishBeforeSignIn({ secret: dave, audience: APP, registry: REGISTRY, appId: APP, fetch }),
    ).rejects.toBeInstanceOf(DeviceAccountUpdateRequiredError);
    expect(tokenMechanism(signIn(dave))).toBe("ed25519");
  });

  it("a restored secret publishes the same key again and signs in with it", async () => {
    const erin = generateSecret();
    const first = backend(200);
    await publishBeforeSignIn({
      secret: erin,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch: first.fetch,
    });
    // A new device: no mark, only the secret.
    forgetPublishedMarks();
    const second = backend(200);
    await publishBeforeSignIn({
      secret: erin,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch: second.fetch,
    });
    expect(second.posts[0]!.body.publicKey).toBe(first.posts[0]!.body.publicKey);
    expect(tokenMechanism(signIn(erin))).toBe(COMPOSITE_PROOF_MECHANISM);
  });
});

describe("checking a local-first token", () => {
  it("refuses a composite token without its published key, and accepts it with it", async () => {
    const frank = generateSecret();
    await publishBeforeSignIn({
      secret: frank,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch: backend(200).fetch,
    });
    const token = signIn(frank);
    expect(() => verifyLocalFirstToken(token, APP)).toThrow("unknown key");
    expect(verifyLocalFirstToken(token, APP, compositePublicKeyOf(frank))).toBe(
      identityOf(frank).subject,
    );
  });
});

describe("a refused sign-in on a client", () => {
  it("reads 'update the app' from the server's words when a native link says only 'disabled'", () => {
    const message = "post_quantum_required: this app requires post-quantum sign-in";
    expect(authFailureReasonOf("disabled", message)).toBe("update_required");
    expect(authFailureReasonOf("disabled", "local-first auth disabled")).toBe("disabled");
    expect(authFailureReasonOf("disabled")).toBe("disabled");
  });
});
