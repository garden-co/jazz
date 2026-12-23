// The worker connection a Db starts before its runtime loads: only for a
// config that already carries its token and its encrypted app's schema, as
// the Db resolves it for a token (no secret, no cookie, no admin secret).
import { describe, expect, it, vi } from "vitest";
import { app as plainApp } from "../../tests/typed-app/apps/thin/jazz.generated.js";

vi.mock("../accounts/config-capability.js", () => ({
  assertAccountConfig: () => undefined,
  copyAccountConfigAdmission: () => undefined,
}));

import { startBrowserWorkerConnection, type DbConfig } from "./db.js";
import type { RuntimeSource } from "./runtime-source.js";

const base64Url = (value: object) => Buffer.from(JSON.stringify(value)).toString("base64url");
const jwt = `${base64Url({ alg: "none" })}.${base64Url({ sub: "subject", iss: "https://issuer.test" })}.signature`;

const config = {
  appId: "early-connection-app",
  accountId: "00000000-0000-4000-8000-0000000000a1",
  accountRegistryAuthority: "https://registry.test",
  jwtToken: jwt,
  driver: { type: "persistent" },
  encryption: { app: plainApp },
} as unknown as DbConfig;

function fakeRuntimeSource() {
  const early = { schemaKey: "schema", adopt: vi.fn(), shutdown: vi.fn(async () => undefined) };
  const raw = {
    admitConfig: vi.fn(),
    startBrowserWorkerConnection: vi.fn(() => early),
  };
  return { source: raw as unknown as RuntimeSource<DbConfig>, raw, early };
}

describe("an early browser worker connection from the Db", () => {
  it("starts for a config with its token and its encrypted app", () => {
    const { source, raw, early } = fakeRuntimeSource();
    expect(startBrowserWorkerConnection(config, source)).toBe(early);
    expect(raw.admitConfig).toHaveBeenCalledOnce();
    expect(raw.startBrowserWorkerConnection).toHaveBeenCalledOnce();
  });

  it.each([
    ["a secret to mint from", { secret: "secret" }],
    ["a cookie session", { cookieSession: { user_id: "alice", claims: {} } }],
    ["an admin secret", { adminSecret: "admin" }],
    ["no token", { jwtToken: undefined }],
    ["no encrypted app", { encryption: undefined }],
  ])("does not start for a config with %s", (_what, overrides) => {
    const { source, raw } = fakeRuntimeSource();
    expect(
      startBrowserWorkerConnection({ ...config, ...overrides } as DbConfig, source),
    ).toBeUndefined();
    expect(raw.admitConfig).not.toHaveBeenCalled();
    expect(raw.startBrowserWorkerConnection).not.toHaveBeenCalled();
  });

  it("leaves the client to connect as usual when starting fails", () => {
    const { source, raw } = fakeRuntimeSource();
    raw.startBrowserWorkerConnection.mockImplementation(() => {
      throw new Error("no worker");
    });
    expect(startBrowserWorkerConnection(config, source)).toBeUndefined();
  });
});
