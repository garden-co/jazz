import { NATIVE_RELAY_ABI_V1 } from "jazz-rn/native-relay-abi";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createAccountManager } from "./create-account-manager.js";
import { accountToken } from "../accounts/enrollment.js";
import { accountRegistryUrl } from "../accounts/context.js";
import { formatAuthSecret } from "../runtime/auth-secret-codec.js";
import { identityOf } from "../local-first-auth/identity.js";
import {
  DeviceAccountUpdateRequiredError,
  authorTokenFor,
  forgetPublishedMarks,
} from "../runtime/local-first-sign-in.js";

const mocks = vi.hoisted(() => ({ install: vi.fn() }));
vi.mock("jazz-rn/relay", () => ({ installNativeForegroundRuntime: mocks.install }));
afterEach(() => {
  vi.unstubAllGlobals();
  vi.clearAllMocks();
  forgetPublishedMarks();
});

function store() {
  let value: string | null = null;
  return {
    async read() {
      return value;
    },
    async update(transform: (current: string | null) => string) {
      value = transform(value);
    },
  };
}

/** A native relay whose mints name the kind of token they are. */
function nativeRelay() {
  const seed = new Uint8Array(32).fill(7);
  const { subject } = identityOf(formatAuthSecret(seed));
  const token = (kind: string) =>
    `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: subject }))}.${kind}`;
  return {
    abiVersion: NATIVE_RELAY_ABI_V1,
    accountSecret: vi.fn(() => seed),
    mintLocalFirstToken: vi.fn(
      (_seed: Uint8Array, _audience: string, _ttl: number, _now: number, composite?: boolean) =>
        token(composite ? "composite" : "ed25519"),
    ),
    openAttached: vi.fn(),
  };
}

describe("React Native post-quantum sign-in", () => {
  const config = { appId: "native-pq", serverUrl: "https://core.example", store: store() };
  const registry = accountRegistryUrl(config.serverUrl, config.appId);

  it("publishes the device account's key before it signs in, then signs in with the composite token natively", async () => {
    const native = nativeRelay();
    mocks.install.mockReturnValue(native);
    const fetch = vi.fn(async (_url: string, _init?: RequestInit) =>
      Response.json({ account: "d31c2893-e3f2-5285-9034-66bb6757657c", published: true }),
    );
    vi.stubGlobal("fetch", fetch);
    const manager = await createAccountManager(config, { publishesKeys: true });
    const token = await accountToken(manager.createLocalFirst(), registry);

    expect(fetch).toHaveBeenCalledOnce();
    expect(fetch.mock.calls[0]![0]).toBe(`${registry}/device-account-key`);
    expect(token.endsWith(".composite")).toBe(true);
    expect(native.mintLocalFirstToken).toHaveBeenCalledWith(
      expect.any(Uint8Array),
      expect.any(String),
      3600,
      expect.any(Number),
      true,
    );
    // The client's own runtime gets the Ed25519 twin as its author proof.
    expect(authorTokenFor(token).endsWith(".ed25519")).toBe(true);
  });

  it("stops with an update-required error when the app refuses Ed25519 for the account", async () => {
    mocks.install.mockReturnValue(nativeRelay());
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("{}", { status: 426 })),
    );
    const manager = await createAccountManager(config, { publishesKeys: true });
    await expect(accountToken(manager.createLocalFirst(), registry)).rejects.toBeInstanceOf(
      DeviceAccountUpdateRequiredError,
    );
  });
});
