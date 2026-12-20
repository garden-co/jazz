import { createHash } from "node:crypto";
import { beforeEach, expect, it, vi } from "vitest";
import { accountToken } from "../accounts/enrollment.js";
import { accountRegistryUrl } from "../accounts/context.js";
import { createAccountManager } from "./create-account-manager.js";

const mocks = vi.hoisted(() => ({
  install: vi.fn(),
  get: vi.fn(),
  set: vi.fn(),
}));
vi.mock("jazz-nitro-ui", () => ({
  installNativeForegroundRuntime: mocks.install,
  jazzPlatform: () => ({
    storageRoot: "/data/jazz",
    secureGet: mocks.get,
    secureSet: mocks.set,
    sha256Hex: (value: string) => createHash("sha256").update(value).digest("hex"),
  }),
}));

let locked = false;
let sequence = 0;
let values: Map<string, string>;
const native = {
  withAccountStoreLock: vi.fn((callback: () => void) => {
    expect(locked).toBe(false);
    locked = true;
    try {
      callback();
    } finally {
      locked = false;
    }
  }),
  accountSecret: () => new Uint8Array(32).fill(++sequence),
  mintLocalFirstToken: (secret: Uint8Array) =>
    `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: `native-test-${secret[0]}` }))}.signature`,
};
const config = { appId: "nitro-ui-accounts", serverUrl: "https://core.example" };
const registry = accountRegistryUrl(config.serverUrl, config.appId);

beforeEach(() => {
  vi.clearAllMocks();
  sequence = 0;
  locked = false;
  values = new Map();
  mocks.install.mockReturnValue(native);
  mocks.get.mockImplementation((key: string) => values.get(key));
  mocks.set.mockImplementation((key: string, value: string) => {
    expect(locked).toBe(true);
    values.set(key, value);
  });
});

it("merges independently prepared managers under the native lock and restores selection", async () => {
  const first = await createAccountManager(config);
  const second = await createAccountManager(config);
  const a = first.createLocalFirst();
  const b = second.createLocalFirst();
  await Promise.all([accountToken(a, registry), accountToken(b, registry)]);
  expect(a.id).not.toBe(b.id);
  const saved = JSON.parse([...values.values()][0]!);
  expect(saved.roots).toHaveLength(2);
  const restored = await createAccountManager(config);
  expect(restored.getLoggedIn()?.id).toBe(b.id);
  expect(native.withAccountStoreLock).toHaveBeenCalled();
});

it("keys selections like Expo, per registry, environment and profile", async () => {
  for (const override of [
    {},
    { serverUrl: "https://other.example" },
    { appId: "other-app" },
    { env: "production" },
    { profile: "other" },
  ]) {
    const scoped = { ...config, ...override };
    const manager = await createAccountManager(scoped);
    expect(manager.getLoggedIn()).toBeUndefined();
    await accountToken(
      manager.createLocalFirst(),
      accountRegistryUrl(scoped.serverUrl, scoped.appId),
    );
  }
  expect(values.size).toBe(5);
  const scope = JSON.stringify(["jazz-account-selection-v1", registry, "dev", "default"]);
  expect(
    values.has(`jazz.account-selection-v1.${createHash("sha256").update(scope).digest("hex")}`),
  ).toBe(true);
});

it("fails closed without native atomic storage and preserves stored roots on write failure", async () => {
  mocks.install.mockReturnValue({ ...native, withAccountStoreLock: undefined });
  await expect(createAccountManager(config)).rejects.toThrow("atomic account storage");
  expect(mocks.get).not.toHaveBeenCalled();
  mocks.install.mockReturnValue(native);
  const first = await createAccountManager(config);
  await accountToken(first.createLocalFirst(), registry);
  const before = [...values.entries()];
  mocks.set.mockImplementationOnce(() => {
    throw new Error("keychain unavailable");
  });
  await expect(accountToken(first.createLocalFirst(), registry)).rejects.toThrow(
    "keychain unavailable",
  );
  expect([...values.entries()]).toEqual(before);
  expect(locked).toBe(false);
});
