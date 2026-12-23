import { createHash } from "node:crypto";
import { NATIVE_RELAY_ABI_V1 } from "jazz-rn/native-relay-abi";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createAccountManager } from "./create-account-manager.js";
import { accountToken } from "../accounts/enrollment.js";
import { accountRegistryUrl } from "../accounts/context.js";
import { formatAuthSecret } from "../runtime/auth-secret-codec.js";
import { identityOf } from "../local-first-auth/identity.js";
import { authorTokenFor, forgetPublishedMarks } from "../runtime/local-first-sign-in.js";

const native = vi.hoisted(() => ({ install: (): unknown => undefined }));
vi.mock("jazz-nitro-ui", () => {
  const values = new Map<string, string>();
  return {
    installNativeForegroundRuntime: () => native.install(),
    jazzPlatform: () => ({
      storageRoot: "/data/jazz",
      secureGet: (key: string) => values.get(key),
      secureSet: (key: string, value: string) => void values.set(key, value),
      sha256Hex: (value: string) => createHash("sha256").update(value).digest("hex"),
    }),
  };
});
afterEach(() => {
  vi.unstubAllGlobals();
  forgetPublishedMarks();
});

/** A native relay whose mints name the kind of token they are. */
function nativeRelay() {
  const seed = new Uint8Array(32).fill(9);
  const { subject } = identityOf(formatAuthSecret(seed));
  const token = (kind: string) =>
    `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: subject }))}.${kind}`;
  const mints: boolean[] = [];
  return {
    mints,
    abiVersion: NATIVE_RELAY_ABI_V1,
    accountSecret: () => seed,
    withAccountStoreLock: (callback: () => void) => callback(),
    mintLocalFirstToken: (
      _seed: Uint8Array,
      _audience: string,
      _ttl: number,
      _now: number,
      composite?: boolean,
    ) => {
      mints.push(!!composite);
      return token(composite ? "composite" : "ed25519");
    },
    openAttached: () => {},
  };
}

describe("NitroUI post-quantum sign-in", () => {
  const config = { appId: "nitro-ui-pq", serverUrl: "https://core.example" };
  const registry = accountRegistryUrl(config.serverUrl, config.appId);

  it("publishes the device account's key, then signs in with the composite token natively", async () => {
    const relay = nativeRelay();
    native.install = () => relay;
    const fetch = vi.fn(async (_url: string, _init?: RequestInit) =>
      Response.json({ account: "d31c2893-e3f2-5285-9034-66bb6757657c", published: true }),
    );
    vi.stubGlobal("fetch", fetch);
    const manager = await createAccountManager(config, { publishesKeys: true });
    const token = await accountToken(manager.createLocalFirst(), registry);

    expect(fetch).toHaveBeenCalledOnce();
    expect(fetch.mock.calls[0]![0]).toBe(`${registry}/device-account-key`);
    expect(token.endsWith(".composite")).toBe(true);
    expect(relay.mints).toContain(true);
    expect(authorTokenFor(token).endsWith(".ed25519")).toBe(true);
  });
});
