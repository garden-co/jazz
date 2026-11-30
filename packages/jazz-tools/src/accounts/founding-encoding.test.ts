// Durable encodings of the founding record (AGENTS.md "Durable encodings"):
// what a browser has already written must keep reading the same way.
import { afterEach, expect, it, vi } from "vitest";
import { foundingKey } from "./persistence.js";
import { formatAuthSecret } from "../runtime/auth-secret-codec.js";
import { createAccountManagerWithMinter } from "./account-manager-core.js";
import { ensureAutomaticLocalFirst } from "./persistence.js";

afterEach(() => vi.unstubAllGlobals());

it("keys a root's founding by sha256('jazz-account-founding-v1\\0' + root), first 32 hex digits", () => {
  const root = formatAuthSecret(new Uint8Array(32));
  expect(root).toBe("jazz-auth-v1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
  expect(foundingKey(root)).toBe("940bbdee88ce46b95e25b553e3d37721");
});

it("keeps the side copy at jazz-account-founding-v1:<registry>:<env>", async () => {
  const items = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    get length() {
      return items.size;
    },
    key: (index: number) => [...items.keys()][index] ?? null,
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
    removeItem: (key: string) => void items.delete(key),
  });
  vi.stubGlobal("navigator", {
    locks: { request: async (_: string, run: () => unknown) => run() },
  });
  const appId = "0e3b8a6e-5c0d-4c51-9a4f-0d8a7f1f9b21";
  const mintToken = (secret: string, audience: string) =>
    `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: secret.slice(13), aud: audience }))}.sig`;
  const accounts = await createAccountManagerWithMinter(
    { serverUrl: "https://app.example.com/jazz", fetch: async () => Response.json({ appId }) },
    mintToken,
  );
  await ensureAutomaticLocalFirst(accounts);
  const keys = [...items.keys()].filter((key) => key.startsWith("jazz-account-founding-v1:"));
  expect(keys).toHaveLength(1);
  expect(keys[0]).toMatch(
    /^jazz-account-founding-v1:https%3A%2F%2Fapp\.example\.com%2Fjazz%2Fapps%2F[0-9a-f-]{36}%2Faccounts:dev$/,
  );
  expect(JSON.parse(items.get(keys[0]!)!)).toMatchObject({ foundingApp: appId });
});
