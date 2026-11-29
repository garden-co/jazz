// The default browser store keeps a copy of the founding record beside the
// selection, so a write by an older client (a tab loaded before a deploy, a
// rollback) that drops it doesn't move a key's account to its endpoint id.
import { afterEach, describe, expect, it, vi } from "vitest";
import { createAccountManagerWithMinter } from "./account-manager-core.js";
import {
  deviceFoundingApp,
  ensureAutomaticLocalFirst,
  primeRestoredFounding,
} from "./persistence.js";
import { encryptionAppIdOf, exportLocalFirstSecret, localFirstFoundingOf } from "./enrollment.js";
import { generateAuthSecret } from "../runtime/auth-secret-store.js";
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

describe("restoring a device key this browser doesn't keep", () => {
  const routes = (founded: "app" | "endpoint" | null | "offline", named = APP_ID) =>
    vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      if (new Headers(init?.headers).has("authorization")) {
        if (founded === "offline") throw new TypeError("Failed to fetch");
        return Response.json({ appId: named, founded });
      }
      return Response.json({ appId: named });
    });

  it.each([
    ["app", APP_ID],
    ["endpoint", undefined],
  ] as const)(
    "opens the account its backend says it was founded as (%s)",
    async (founded, expected) => {
      browser();
      const fetch = routes(founded);
      const accounts = await createAccountManagerWithMinter(
        { serverUrl, fetch: fetch as unknown as typeof globalThis.fetch },
        mintToken,
      );
      await ensureAutomaticLocalFirst(accounts);
      const backup = generateAuthSecret();
      await primeRestoredFounding(accounts, backup);
      const restored = accounts.restoreLocalFirst(backup);
      expect(localFirstFoundingOf(restored)).toBe(expected);
      const namespace = expected ?? endpointNamespace();
      expect(restored.id).toBe(localFirstAccountId(namespace, restored.identity.subject));
      // It proves the key it restores, signed by that key.
      const proof = new Headers(fetch.mock.calls.at(-1)![1]?.headers).get("authorization");
      expect(proof).toMatch(/^Bearer /);
      expect(JSON.parse(atob(proof!.slice(7).split(".")[1]!))).toMatchObject({
        sub: backup.slice("jazz-auth-v1:".length),
      });
    },
  );

  it("founds a key the core doesn't know as a new one, under the app id", async () => {
    browser();
    const accounts = await createAccountManagerWithMinter(
      { serverUrl, fetch: routes(null) as unknown as typeof globalThis.fetch },
      mintToken,
    );
    const backup = generateAuthSecret();
    await primeRestoredFounding(accounts, backup);
    expect(localFirstFoundingOf(accounts.restoreLocalFirst(backup))).toBe(APP_ID);
  });

  it("keeps a kept key's own namespace without asking", async () => {
    browser();
    const fetch = routes("endpoint");
    const accounts = await createAccountManagerWithMinter(
      { serverUrl, fetch: fetch as unknown as typeof globalThis.fetch },
      mintToken,
    );
    const guest = (await ensureAutomaticLocalFirst(accounts))!;
    const root = exportLocalFirstSecret(guest);
    const calls = fetch.mock.calls.length;
    await primeRestoredFounding(accounts, root);
    expect(fetch.mock.calls.length).toBe(calls);
    expect(accounts.restoreLocalFirst(root).id).toBe(guest.id);
  });
});

/** The endpoint scope a client of `serverUrl` founds under. */
function endpointNamespace(): string {
  return "https://app.example.com/jazz";
}

describe("restoring a key while the backend can't say where it was founded", () => {
  it("refuses, binds nothing, and restores it to its own account once online", async () => {
    browser();
    let online = false;
    const fetch = vi.fn(async (_input: RequestInfo | URL, init?: RequestInit) => {
      if (new Headers(init?.headers).has("authorization")) {
        if (!online) throw new TypeError("Failed to fetch");
        return Response.json({ appId: APP_ID, founded: "endpoint" });
      }
      return Response.json({ appId: APP_ID });
    });
    const accounts = await createAccountManagerWithMinter(
      { serverUrl, fetch: fetch as unknown as typeof globalThis.fetch },
      mintToken,
    );
    await ensureAutomaticLocalFirst(accounts);
    const backup = generateAuthSecret();
    await expect(primeRestoredFounding(accounts, backup)).rejects.toMatchObject({
      code: "device_account_restore_needs_backend",
    });
    online = true;
    await primeRestoredFounding(accounts, backup);
    const restored = accounts.restoreLocalFirst(backup);
    expect(localFirstFoundingOf(restored)).toBeUndefined();
    expect(restored.id).toBe(localFirstAccountId(endpointNamespace(), restored.identity.subject));
  });

  it("restores under the endpoint behind a backend that founds nothing under the app id", async () => {
    browser();
    const accounts = await createAccountManagerWithMinter(
      { serverUrl, fetch: (async () => Response.json({})) as unknown as typeof globalThis.fetch },
      mintToken,
    );
    const backup = generateAuthSecret();
    await primeRestoredFounding(accounts, backup);
    expect(accounts.restoreLocalFirst(backup).id).toBe(
      localFirstAccountId(endpointNamespace(), backup.slice("jazz-auth-v1:".length)),
    );
  });
});

describe("restoring behind a backend that names no app id", () => {
  const silent = (status: 404 | 200) =>
    vi.fn(async () =>
      status === 404 ? new Response("Not found", { status }) : Response.json({}),
    ) as unknown as typeof globalThis.fetch;

  it.each([404, 200] as const)(
    "an encrypting app refuses (a misrouted proxy, %i) and keeps its record unchanged",
    async (status) => {
      const items = browser();
      // The device founded under the app id first, online.
      const first = await createAccountManagerWithMinter(
        { serverUrl, fetch: (async () => Response.json({ appId: APP_ID })) as never },
        mintToken,
        { encrypts: true },
      );
      await ensureAutomaticLocalFirst(first);
      const accounts = await createAccountManagerWithMinter(
        { serverUrl, fetch: silent(status) },
        mintToken,
        { encrypts: true },
      );
      await new Promise((resolve) => setTimeout(resolve, 0));
      const before = new Map(items);
      const backup = generateAuthSecret();
      await expect(primeRestoredFounding(accounts, backup)).rejects.toMatchObject({
        code: "device_account_restore_needs_backend",
      });
      expect(new Map(items)).toEqual(before);
    },
  );

  it.each([404, 200] as const)(
    "a plain app restores under the endpoint, as an older backend founds (%i)",
    async (status) => {
      browser();
      const accounts = await createAccountManagerWithMinter(
        { serverUrl, fetch: silent(status) },
        mintToken,
      );
      const backup = generateAuthSecret();
      await primeRestoredFounding(accounts, backup);
      expect(accounts.restoreLocalFirst(backup).id).toBe(
        localFirstAccountId(endpointNamespace(), backup.slice("jazz-auth-v1:".length)),
      );
    },
  );
});

it("a backend sign-in on a device that hasn't learned the app id learns it first", async () => {
  browser();
  const order: string[] = [];
  let online = false;
  const fetch = vi.fn(async (input: RequestInfo | URL) => {
    const url = String(input);
    if (url.endsWith("/founding")) {
      order.push("founding");
      return online ? Response.json({ appId: APP_ID }) : new Response("busy", { status: 503 });
    }
    order.push(url.slice(url.lastIndexOf("/") + 1));
    if (url.endsWith("/backend-sign-in"))
      return Response.json({
        identity: { issuer: "jazz:backend", subject: "alice" },
        account: "0a000000-0000-4000-8000-0000000000a1",
        claims: {},
      });
    return new Response("signed_out", { status: 401 });
  });
  // Started while its backend couldn't answer: it knows no app id yet.
  const accounts = await createAccountManagerWithMinter(
    { serverUrl, fetch: fetch as unknown as typeof globalThis.fetch, bearer: async () => "t" },
    mintToken,
  );
  expect(deviceFoundingApp(accounts)).toBeUndefined();
  online = true;
  const user = await accounts.loginWithBackend();
  expect(order.lastIndexOf("founding")).toBeLessThan(order.indexOf("backend-sign-in"));
  expect(encryptionAppIdOf(user)).toBe(APP_ID);
});

it("a remembered backend user reopened before the app id is learned encrypts under it once learned", async () => {
  const items = browser();
  // A device that remembers its backend user from before it learned the app id.
  const signIn = await createAccountManagerWithMinter(
    {
      serverUrl,
      fetch: (async (input: RequestInfo | URL) =>
        String(input).endsWith("/backend-sign-in")
          ? Response.json({
              identity: { issuer: "jazz:backend", subject: "alice" },
              account: "0a000000-0000-4000-8000-0000000000a1",
              claims: {},
            })
          : new Response("Not found", { status: 404 })) as unknown as typeof globalThis.fetch,
      bearer: async () => "t",
    },
    mintToken,
  );
  await signIn.loginWithBackend();
  await vi.waitFor(() =>
    expect(
      [...items.entries()].some(
        ([key, value]) =>
          key.startsWith("jazz-account-selection-v1:") && value.includes('"backendUser"'),
      ),
    ).toBe(true),
  );
  for (const [key, value] of items)
    if (key.startsWith("jazz-account-founding-v1:")) items.delete(key);
    else if (key.startsWith("jazz-account-selection-v1:")) {
      const record = JSON.parse(value);
      delete record.foundingApp;
      items.set(key, JSON.stringify(record));
    }
  // It reopens the user as it starts, then learns the app id.
  const reopened = await createAccountManagerWithMinter(
    {
      serverUrl,
      fetch: (async () => Response.json({ appId: APP_ID })) as unknown as typeof globalThis.fetch,
      bearer: async () => "t",
    },
    mintToken,
  );
  const user = reopened.getLoggedIn()!;
  expect(user.identity.subject).toBe("alice");
  expect(encryptionAppIdOf(user)).toBe(APP_ID);
});

it("doesn't wait past its timeout on an app fetch that ignores the abort signal", async () => {
  browser();
  vi.useFakeTimers();
  try {
    const never = vi.fn(() => new Promise<Response>(() => {}));
    let ready = false;
    const preparing = createAccountManagerWithMinter(
      { serverUrl, fetch: never as unknown as typeof globalThis.fetch },
      mintToken,
    ).then((accounts) => {
      ready = true;
      return accounts;
    });
    await vi.advanceTimersByTimeAsync(6_000);
    expect(ready).toBe(true);
    const guest = (await ensureAutomaticLocalFirst(await preparing))!;
    expect(localFirstFoundingOf(guest)).toBeUndefined();
  } finally {
    vi.useRealTimers();
  }
});
