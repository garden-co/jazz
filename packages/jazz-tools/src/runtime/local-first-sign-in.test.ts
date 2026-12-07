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
  renewsAfterRefusal,
} from "./local-first-sign-in.js";
import { isRenewableAuthFailure } from "./auth-state.js";
import { reusableLocalFirstToken } from "../accounts/persistence.js";
import { signToken } from "../local-first-auth/identity.js";
import { signCompositeToken } from "../local-first-auth/composite.js";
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
    // A 200 as a backend that took the publish answers it.
    return status === 200
      ? Response.json({ account: "d31c2893-e3f2-5285-9034-66bb6757657c", published: true })
      : new Response(null, { status });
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

describe("recovering a post-quantum sign-in", () => {
  const publishTo = (secret: string, registry: string, fetch: typeof globalThis.fetch) =>
    publishBeforeSignIn({ secret, audience: APP, registry, appId: APP, fetch });

  it("counts a 200 only with the answer of a backend that took the publish", async () => {
    const grace = generateSecret();
    // A proxy, or a route that isn't the publish route, can say 200 too.
    const proxy = (async () => new Response("<html>ok</html>")) as unknown as typeof fetch;
    await publishTo(grace, REGISTRY, proxy);
    expect(tokenMechanism(signIn(grace))).toBe("ed25519");
    await publishTo(grace, REGISTRY, backend(200).fetch);
    expect(tokenMechanism(signIn(grace))).toBe(COMPOSITE_PROOF_MECHANISM);
  });

  it("keeps a published mark per server: another server of the same app id publishes again", async () => {
    const heidi = generateSecret();
    const production = backend(200);
    await publishTo(heidi, REGISTRY, production.fetch);
    expect(tokenMechanism(signIn(heidi))).toBe(COMPOSITE_PROOF_MECHANISM);
    // Staging shares the app id but has never seen the key.
    const staging = backend(404);
    await publishTo(heidi, "https://staging.example/jazz/apps/" + APP + "/accounts", staging.fetch);
    expect(staging.posts).toHaveLength(1);
    expect(tokenMechanism(signIn(heidi))).toBe("ed25519");
    // Back on production, the mark it kept still holds: no second publish.
    await publishTo(heidi, REGISTRY, production.fetch);
    expect(production.posts).toHaveLength(1);
    expect(tokenMechanism(signIn(heidi))).toBe(COMPOSITE_PROOF_MECHANISM);
  });

  it("drops a stale mark when a composite token is refused, and publishes again", async () => {
    const ivan = generateSecret();
    const server = backend(200);
    await publishTo(ivan, REGISTRY, server.fetch);
    const composite = signIn(ivan);
    expect(tokenMechanism(composite)).toBe(COMPOSITE_PROOF_MECHANISM);
    // The core lost the key (a reset or restored core): the composite token
    // is refused as invalid, which a renewal must be able to fix.
    expect(renewsAfterRefusal(composite, "invalid")).toBe(true);
    expect(tokenMechanism(signIn(ivan))).toBe("ed25519");
    await publishTo(ivan, REGISTRY, server.fetch);
    expect(server.posts).toHaveLength(2);
    expect(tokenMechanism(signIn(ivan))).toBe(COMPOSITE_PROOF_MECHANISM);
    // Other refusals of a composite token keep the mark.
    expect(renewsAfterRefusal(signIn(ivan), "revoked")).toBe(false);
    expect(tokenMechanism(signIn(ivan))).toBe(COMPOSITE_PROOF_MECHANISM);
  });

  it("publishes once more after a 426 on an Ed25519 token; update_required doesn't renew otherwise", async () => {
    const judy = generateSecret();
    // The publish failed (offline, or past its timeout): Ed25519.
    const offline = (async () => {
      throw new TypeError("fetch failed");
    }) as unknown as typeof fetch;
    await publishTo(judy, REGISTRY, offline);
    const ed25519 = signIn(judy);
    expect(tokenMechanism(ed25519)).toBe("ed25519");
    // update_required alone never renews a token.
    expect(isRenewableAuthFailure("update_required")).toBe(false);
    // One more try is allowed, and only one until a publish succeeds.
    expect(renewsAfterRefusal(ed25519, "update_required")).toBe(true);
    expect(renewsAfterRefusal(ed25519, "update_required")).toBe(false);
    await publishTo(judy, REGISTRY, backend(200).fetch);
    expect(tokenMechanism(signIn(judy))).toBe(COMPOSITE_PROOF_MECHANISM);
    expect(renewsAfterRefusal(ed25519, "update_required")).toBe(true);
    // A composite token refused for want of an update is final.
    expect(renewsAfterRefusal(signIn(judy), "update_required")).toBe(false);
    // Not a device account's token: nothing to recover.
    expect(renewsAfterRefusal("a.b.c", "update_required")).toBe(false);
  });
});

describe("reusing a kept token", () => {
  it("reuses a fresh Ed25519 token, but not one from before its identity published, nor a composite one without its author twin", async () => {
    const kim = generateSecret();
    const now = Math.floor(Date.now() / 1000);
    const ed25519 = signToken(kim, { audience: APP, ttlSeconds: 3600, now });
    expect(reusableLocalFirstToken(ed25519, APP, now)).toBe(true);
    // A composite token kept from another load has no Ed25519 twin here.
    const kept = signCompositeToken(kim, { audience: APP, ttlSeconds: 3600, now });
    expect(reusableLocalFirstToken(kept, APP, now)).toBe(false);
    await publishBeforeSignIn({
      secret: kim,
      audience: APP,
      registry: REGISTRY,
      appId: APP,
      fetch: backend(200).fetch,
    });
    // Published since: the Ed25519 token is not reused.
    expect(reusableLocalFirstToken(ed25519, APP, now)).toBe(false);
    // A composite token minted here, with its twin, is.
    expect(reusableLocalFirstToken(signIn(kim), APP, now)).toBe(true);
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
