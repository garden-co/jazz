// The default browser store keeps a copy of the founding record beside the
// selection, so a write by an older client (a tab loaded before a deploy, a
// rollback) that drops it doesn't move a key's account to its endpoint id.
import { afterEach, expect, it, vi } from "vitest";
import { createAccountManagerWithMinter } from "./account-manager-core.js";
import { ensureAutomaticLocalFirst } from "./persistence.js";
import { localFirstFoundingOf } from "./enrollment.js";
import { localFirstAccountId } from "./local-first.js";

const APP_ID = "0e3b8a6e-5c0d-4c51-9a4f-0d8a7f1f9b21";
const serverUrl = "https://app.example.com/jazz";
const mintToken = (secret: string, audience: string) =>
  `e30.${btoa(
    JSON.stringify({
      iss: "urn:jazz:local-first",
      sub: secret.slice("jazz-auth-v1:".length),
      aud: audience,
    }),
  )}.sig`;

function browser() {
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
  return items;
}

afterEach(() => vi.unstubAllGlobals());

const backend = (body: unknown, status = 200) =>
  vi.fn(async (_input: RequestInfo | URL) => Response.json(body, { status }));

it("asks the backend at <registry>/founding and founds under the id it names", async () => {
  browser();
  const fetch = backend({ appId: APP_ID });
  const accounts = await createAccountManagerWithMinter({ serverUrl, fetch }, mintToken);
  const guest = (await ensureAutomaticLocalFirst(accounts))!;
  expect(String(fetch.mock.calls[0]![0])).toMatch(
    /^https:\/\/app\.example\.com\/jazz\/apps\/[0-9a-f-]{36}\/accounts\/founding$/,
  );
  expect(localFirstFoundingOf(guest)).toBe(APP_ID);
  expect(guest.id).toBe(localFirstAccountId(APP_ID, guest.identity.subject));
});

it("treats a backend without the route (404) as naming no app id", async () => {
  browser();
  const accounts = await createAccountManagerWithMinter(
    { serverUrl, fetch: backend("Not found", 404) },
    mintToken,
  );
  const guest = (await ensureAutomaticLocalFirst(accounts))!;
  expect(localFirstFoundingOf(guest)).toBeUndefined();
});

it("a client that names its scope keeps founding under it and never asks", async () => {
  browser();
  const fetch = backend({ appId: APP_ID });
  const scope = "0a590000-0000-4000-8000-000000000059";
  const accounts = await createAccountManagerWithMinter({ serverUrl, scope, fetch }, mintToken);
  const guest = (await ensureAutomaticLocalFirst(accounts))!;
  expect(fetch).not.toHaveBeenCalled();
  expect(guest.id).toBe(localFirstAccountId(scope, guest.identity.subject));
});

it("restores a key's founding after an older client rewrote the selection without it", async () => {
  const items = browser();
  const fetch = backend({ appId: APP_ID });
  const first = await createAccountManagerWithMinter({ serverUrl, fetch }, mintToken);
  const guest = (await ensureAutomaticLocalFirst(first))!;
  const selectionKey = [...items.keys()].find((key) =>
    key.startsWith("jazz-account-selection-v1:"),
  )!;
  const record = JSON.parse(items.get(selectionKey)!);
  expect(record.foundingApp).toBe(APP_ID);
  // An older client keeps only the fields it knows.
  items.set(
    selectionKey,
    JSON.stringify({ format: record.format, roots: record.roots, selected: record.selected }),
  );
  const offline = vi.fn(async () => {
    throw new TypeError("Failed to fetch");
  });
  const reloaded = await createAccountManagerWithMinter(
    { serverUrl, fetch: offline as unknown as typeof fetch },
    mintToken,
  );
  expect(reloaded.getLoggedIn()?.id).toBe(guest.id);
  expect(localFirstFoundingOf(reloaded.getLoggedIn()!)).toBe(APP_ID);
});

it.each([503, 429, 401, 408])(
  "takes a %i from the founding route for no answer, so an encrypting app waits",
  async (status) => {
    browser();
    let calls = 0;
    const fetch = vi.fn(async () => {
      calls++;
      return calls === 1 ? new Response("busy", { status }) : Response.json({ appId: APP_ID });
    });
    vi.useFakeTimers();
    try {
      const preparing = createAccountManagerWithMinter(
        { serverUrl, fetch: fetch as unknown as typeof globalThis.fetch },
        mintToken,
        { encrypts: true },
      );
      await vi.advanceTimersByTimeAsync(5_000);
      const accounts = await preparing;
      const guest = (await ensureAutomaticLocalFirst(accounts))!;
      expect(calls).toBe(2);
      expect(localFirstFoundingOf(guest)).toBe(APP_ID);
    } finally {
      vi.useRealTimers();
    }
  },
);
