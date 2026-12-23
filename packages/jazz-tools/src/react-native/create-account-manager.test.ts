import { NATIVE_RELAY_ABI_V1 } from "jazz-rn/native-relay-abi";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createAccountManager } from "./create-account-manager.js";
import { createDb } from "./create-db.js";
import { NativeRelayVersionMismatchError } from "./errors.js";
import { testApp } from "../testing/test-app.js";
import { shippedMigrations } from "../runtime/client-migrations.js";
import { accountToken, localFirstFoundingOf } from "../accounts/enrollment.js";
import { localFirstAccountId } from "../accounts/local-first.js";
import { primeRestoredFounding } from "../accounts/persistence.js";
import { formatAuthSecret } from "../runtime/auth-secret-codec.js";
import { clientRegistryUrl } from "../accounts/account-manager-core.js";
import { clientScope } from "../runtime/client-scope.js";
import { accountRegistryUrl } from "../accounts/context.js";

const mocks = vi.hoisted(() => ({ install: vi.fn() }));
vi.mock("jazz-rn/relay", () => ({ installNativeForegroundRuntime: mocks.install }));
vi.mock("../runtime/default-runtime-source.js", () => {
  throw new Error("React Native account preparation must not load the WASM runtime");
});
afterEach(() => {
  vi.unstubAllGlobals();
  vi.clearAllMocks();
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

describe("React Native account preparation", () => {
  it("creates and restores a synchronous account using native entropy and signing without a context", async () => {
    vi.stubGlobal("crypto", undefined);
    const jwt = `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: "00000000-0000-4000-8000-000000000001" }))}.signature`;
    const native = {
      abiVersion: NATIVE_RELAY_ABI_V1,
      accountSecret: vi.fn(() => new Uint8Array(32).fill(7)),
      mintLocalFirstToken: vi.fn(() => jwt),
      openAttached: vi.fn(),
    };
    mocks.install.mockReturnValue(native);
    const config = { appId: "native-accounts", serverUrl: "https://core.example", store: store() };
    const manager = await createAccountManager(config);
    const account = manager.createLocalFirst();
    expect(manager.getLoggedIn()).toBe(account);
    await expect(
      accountToken(account, accountRegistryUrl(config.serverUrl, config.appId)),
    ).resolves.toBe(jwt);
    const restored = await createAccountManager(config);
    expect(restored.getLoggedIn()?.id).toBe(account.id);
    expect(native.accountSecret).toHaveBeenCalledOnce();
    expect(native.mintLocalFirstToken).toHaveBeenCalledWith(
      new Uint8Array(32).fill(7),
      config.appId,
      3600,
      expect.any(Number),
    );
    expect(native.openAttached).not.toHaveBeenCalled();
  });

  it("retains and restores native account identity without browser decoder or Node Buffer globals", async () => {
    const subject = "native-café-🧭";
    const jwt = `e30.${Buffer.from(JSON.stringify({ iss: "urn:jazz:local-first", sub: subject })).toString("base64url")}.signature`;
    vi.stubGlobal("TextDecoder", undefined);
    vi.stubGlobal("Buffer", undefined);
    mocks.install.mockReturnValue({
      accountSecret: () => new Uint8Array(32).fill(7),
      mintLocalFirstToken: () => jwt,
    });
    const config = {
      appId: "native-missing-globals",
      serverUrl: "https://core.example",
      store: store(),
    };
    const manager = await createAccountManager(config);
    const account = manager.createLocalFirst();
    expect(account.identity.subject).toBe(subject);
    await expect(
      accountToken(account, accountRegistryUrl(config.serverUrl, config.appId)),
    ).resolves.toBe(jwt);
    const restored = await createAccountManager(config);
    expect(restored.getLoggedIn()?.id).toBe(account.id);
    expect(restored.getLoggedIn()?.identity.subject).toBe(subject);
  });

  it("rejects a native build without account crypto during preparation", async () => {
    mocks.install.mockReturnValue({ abiVersion: NATIVE_RELAY_ABI_V1, openAttached: vi.fn() });
    await expect(
      createAccountManager({
        appId: "native-accounts",
        serverUrl: "https://core.example",
        store: store(),
      }),
    ).rejects.toThrow("native build with account crypto support");
  });

  it("prepares a handle-bound local context and releases an unused setup on normal shutdown", async () => {
    vi.stubGlobal("crypto", undefined);
    const subject = "00000000-0000-4000-8000-000000000001";
    const jwt = `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: subject }))}.signature`;
    const capability = new Uint8Array(32).fill(9);
    const native = {
      abiVersion: NATIVE_RELAY_ABI_V1,
      accountSecret: vi.fn(() => new Uint8Array(32).fill(7)),
      mintLocalFirstToken: vi.fn(() => jwt),
      beginAccountSession: vi.fn((_request: string) => capability),
      attachAccountSchema: vi.fn(),
      releaseAccountSession: vi.fn(),
      refreshAccountSession: vi.fn(),
      openAttached: vi.fn(),
    };
    mocks.install.mockReturnValue(native);
    const config = { appId: "native-context", serverUrl: "https://core.example", store: store() };
    const manager = await createAccountManager(config);
    const account = manager.createLocalFirst();
    const db = await createDb({ appId: config.appId, account });
    expect(JSON.parse(native.beginAccountSession.mock.calls[0]![0])).toEqual({
      registry: accountRegistryUrl(config.serverUrl, config.appId),
      app_id: config.appId,
      env: "dev",
      account_id: account.id,
      issuer: "urn:jazz:local-first",
      subject,
      jwt,
      server_url: null,
      claims: {},
    });
    expect(native.openAttached).not.toHaveBeenCalled();
    await db.refreshAccountAuth(account);
    expect(native.refreshAccountSession).toHaveBeenCalledExactlyOnceWith(
      capability,
      JSON.stringify({ jwt, claims: {} }),
    );
    await db.shutdown();
    await db.shutdown();
    expect(native.releaseAccountSession).toHaveBeenCalledExactlyOnceWith(capability);
    expect(manager.getLoggedIn()).toBe(account);
  });

  it("attaches the app's shipped migrations with its schema", async () => {
    vi.stubGlobal("crypto", undefined);
    const jwt = `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: "00000000-0000-4000-8000-000000000001" }))}.signature`;
    const attached = new Error("schema attached");
    const native = {
      abiVersion: NATIVE_RELAY_ABI_V1,
      accountSecret: vi.fn(() => new Uint8Array(32).fill(7)),
      mintLocalFirstToken: vi.fn(() => jwt),
      beginAccountSession: vi.fn((_request: string) => new Uint8Array(32).fill(9)),
      attachAccountSchema: vi.fn((_pending: Uint8Array, _schema: string) => {
        throw attached;
      }),
      releaseAccountSession: vi.fn(),
      refreshAccountSession: vi.fn(),
      openAttached: vi.fn(),
    };
    mocks.install.mockReturnValue(native);
    const app = testApp({
      tables: { notes: { columns: { title: "string" } } },
      history: { v1: { tables: { notes: { columns: { body: "string" } } } } },
      migrations: [{ from: "v1", migrate: { notes: { title: { renameFrom: "body" } } } }],
    });
    const migrations = shippedMigrations(app.wasmSchema)!;
    expect(migrations.schemas).toHaveLength(2);
    expect(migrations.migrations).toHaveLength(1);
    const config = { appId: "native-history", serverUrl: "https://core.example", store: store() };
    const manager = await createAccountManager(config);
    const db = await createDb({ appId: config.appId, account: manager.createLocalFirst() });

    await expect(db.all(app.notes)).rejects.toBe(attached);

    const payload = JSON.parse(native.attachAccountSchema.mock.calls[0]![1]);
    expect(Object.keys(payload.tables)).toEqual(["notes"]);
    expect(payload.migrations).toEqual(migrations);
    await db.shutdown();
  });

  // The bearer the worker was admitted with may have expired since.
  it("hands the native worker the app's current bearer on reconnect", async () => {
    const identity = { issuer: "https://issuer.example", subject: "alice" };
    const account = "00000000-0000-4000-8000-00000000000b";
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ account, identity }))),
    );
    const capability = new Uint8Array(32).fill(4);
    const native = {
      abiVersion: NATIVE_RELAY_ABI_V1,
      accountSecret: vi.fn(() => new Uint8Array(32).fill(7)),
      mintLocalFirstToken: vi.fn(() => "unused"),
      beginAccountSession: vi.fn((_request: string) => capability),
      attachAccountSchema: vi.fn(),
      releaseAccountSession: vi.fn(),
      refreshAccountSession: vi.fn(),
      openAttached: vi.fn(),
    };
    mocks.install.mockReturnValue(native);
    // The app's bearer turns over while the client lives, as an access token does.
    let current = "bearer-at-admission";
    const config = {
      appId: "native-bearer-renewal",
      serverUrl: "https://core.example",
      store: store(),
      bearer: vi.fn(async () => current),
    };
    const manager = await createAccountManager(config);
    await manager.loginWithBackend();
    const db = await createDb({
      appId: config.appId,
      serverUrl: config.serverUrl,
      account: manager.getLoggedIn()!,
    });
    expect(JSON.parse(native.beginAccountSession.mock.calls[0]![0]).bearer).toBe(
      "bearer-at-admission",
    );

    current = "bearer-renewed";
    await db.reconnect();

    expect(native.refreshAccountSession).toHaveBeenCalledExactlyOnceWith(
      capability,
      JSON.stringify({ bearer: "bearer-renewed", claims: {} }),
    );
    await db.shutdown();
  });

  it("remembers the backend-signed-in user without a credential, never as an assignment", async () => {
    const identity = { issuer: "https://issuer.example", subject: "alice" };
    const account = "00000000-0000-4000-8000-00000000000a";
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ account, identity }))),
    );
    mocks.install.mockReturnValue({
      abiVersion: NATIVE_RELAY_ABI_V1,
      accountSecret: vi.fn(() => new Uint8Array(32).fill(7)),
      mintLocalFirstToken: vi.fn(() => "unused"),
      openAttached: vi.fn(),
    });
    const accountStore = store();
    const config = {
      appId: "native-retention",
      serverUrl: "https://core.example",
      store: accountStore,
    };
    const manager = await createAccountManager(config);
    await manager.loginWithBackend();
    await vi.waitFor(async () => expect(await accountStore.read()).not.toBeNull());
    const stored = JSON.parse((await accountStore.read())!);
    expect(stored.assignment).toBeUndefined();
    // Remembered so a reload reopens the user; the backend's first answer re-verifies it.
    expect(stored.backendUser).toEqual({
      format: "jazz-backend-user-v1",
      account,
      identity,
      claims: {},
    });
    const reopened = (await createAccountManager(config)).getLoggedIn();
    expect(reopened?.id).toBe(account);
    expect(reopened?.identity).toEqual(identity);
  });
});

// An app names no app id: it syncs with its endpoint, as a browser does. It
// learns the app's real id from its backend and founds new device accounts
// under it, so it shares keys with the app's Node and browser clients.
describe("React Native founding under the app id its backend names", () => {
  const APP_ID = "6f1c1a0e-2b4d-4f7a-9c3e-0d5b8a7e6f10";
  const SERVER = "https://app.example.com/jazz";
  const subject = "00000000-0000-4000-8000-000000000001";
  const jwt = `e30.${btoa(JSON.stringify({ iss: "urn:jazz:local-first", sub: subject }))}.signature`;

  function nativeFactory() {
    const native = {
      abiVersion: NATIVE_RELAY_ABI_V1,
      accountSecret: vi.fn(() => new Uint8Array(32).fill(7)),
      mintLocalFirstToken: vi.fn((_secret: Uint8Array, _audience: string) => jwt),
      beginAccountSession: vi.fn((_request: string) => new Uint8Array(32).fill(9)),
      attachAccountSchema: vi.fn(),
      releaseAccountSession: vi.fn(),
      refreshAccountSession: vi.fn(),
      openAttached: vi.fn(),
    };
    mocks.install.mockReturnValue(native);
    return native;
  }

  /** A backend whose founding route answers `answers` in turn (the last one after that). */
  function backend(...answers: Array<() => Response>) {
    const fetch = vi.fn(async (input: RequestInfo | URL, _init?: RequestInit) => {
      const url = String(input);
      if (!url.endsWith("/accounts/founding")) return new Response(null, { status: 500 });
      const next = answers.length > 1 ? answers.shift()! : answers[0]!;
      return next();
    });
    vi.stubGlobal("fetch", fetch);
    return fetch;
  }

  it("founds a new device account under the app id and states it to native admission", async () => {
    const native = nativeFactory();
    const fetch = backend(() => Response.json({ appId: APP_ID }));
    const config = { serverUrl: SERVER, store: store() };
    const manager = await createAccountManager(config);
    const account = manager.createLocalFirst();

    expect(fetch).toHaveBeenCalledWith(
      `${clientRegistryUrl(config)}/founding`,
      expect.objectContaining({ method: "GET", credentials: "omit" }),
    );
    expect(account.id).toBe(localFirstAccountId(APP_ID, subject));
    expect(localFirstFoundingOf(account)).toBe(APP_ID);
    // Its tokens stay signed for the endpoint it syncs with.
    await expect(accountToken(account, clientRegistryUrl(config))).resolves.toBe(jwt);
    expect(native.mintLocalFirstToken).toHaveBeenCalledWith(
      expect.any(Uint8Array),
      clientScope(config),
      3600,
      expect.any(Number),
    );

    const db = await createDb({ serverUrl: SERVER, account });
    const request = JSON.parse(native.beginAccountSession.mock.calls[0]![0]);
    expect(request).toMatchObject({
      app_id: clientScope(config),
      account_id: localFirstAccountId(APP_ID, subject),
      founding: APP_ID,
      jwt,
    });
    // The backend's proof is for the app id it was founded under.
    expect(native.mintLocalFirstToken).toHaveBeenCalledWith(
      expect.any(Uint8Array),
      APP_ID,
      3600,
      expect.any(Number),
    );
    await db.shutdown();

    // The root keeps its founding when the app opens again, without asking.
    fetch.mockClear();
    const reopened = await createAccountManager(config);
    expect(reopened.getLoggedIn()?.id).toBe(account.id);
    expect(localFirstFoundingOf(reopened.getLoggedIn()!)).toBe(APP_ID);
    expect(fetch).not.toHaveBeenCalled();
  });

  it("reaches the founding route in bearer mode without sending the bearer", async () => {
    nativeFactory();
    const fetch = backend(() => Response.json({ appId: APP_ID }));
    const bearer = vi.fn(async () => "app-token");
    const manager = await createAccountManager({ serverUrl: SERVER, store: store(), bearer });
    expect(manager.createLocalFirst().id).toBe(localFirstAccountId(APP_ID, subject));
    const [, init] = fetch.mock.calls.find(([url]) => String(url).endsWith("/founding"))!;
    expect(new Headers(init?.headers).get("authorization")).toBeNull();
    expect(bearer).not.toHaveBeenCalled();
  });

  it("founds under the endpoint where the backend names no app id, and states no founding", async () => {
    const native = nativeFactory();
    backend(() => new Response(null, { status: 404 }));
    const config = { serverUrl: SERVER, store: store() };
    const account = (await createAccountManager(config)).createLocalFirst();
    expect(account.id).toBe(localFirstAccountId(clientScope(config), subject));
    expect(localFirstFoundingOf(account)).toBeUndefined();
    const db = await createDb({ serverUrl: SERVER, account });
    expect(JSON.parse(native.beginAccountSession.mock.calls[0]![0])).not.toHaveProperty("founding");
    await db.shutdown();
  });

  it("keeps a named scope and never asks", async () => {
    nativeFactory();
    const fetch = backend(() => Response.json({ appId: APP_ID }));
    const scope = "07070707-0707-0707-0707-070707070707";
    const account = (
      await createAccountManager({ serverUrl: SERVER, scope, store: store() })
    ).createLocalFirst();
    expect(account.id).toBe(localFirstAccountId(scope, subject));
    expect(localFirstFoundingOf(account)).toBeUndefined();
    expect(fetch).not.toHaveBeenCalled();
  });

  it("keeps a device account founded under the endpoint there once the backend names an app id", async () => {
    nativeFactory();
    const accounts = store();
    const config = { serverUrl: SERVER, store: accounts };
    backend(() => new Response(null, { status: 404 }));
    const earlier = (await createAccountManager(config)).createLocalFirst();
    await vi.waitFor(async () => expect(await accounts.read()).not.toBeNull());
    backend(() => Response.json({ appId: APP_ID }));
    const reopened = await createAccountManager(config);
    await vi.waitFor(async () =>
      expect(JSON.parse((await accounts.read())!).foundingApp).toBe(APP_ID),
    );
    expect(reopened.getLoggedIn()?.id).toBe(earlier.id);
    expect(localFirstFoundingOf(reopened.getLoggedIn()!)).toBeUndefined();
  });

  it("an encrypting app waits for an answer before it founds its first device account", async () => {
    nativeFactory();
    const fetch = backend(
      () => new Response("core unavailable", { status: 503 }),
      () => Response.json({ appId: APP_ID }),
    );
    const manager = await createAccountManager(
      { serverUrl: SERVER, store: store() },
      { encrypts: true },
    );
    expect(fetch).toHaveBeenCalledTimes(2);
    expect(manager.createLocalFirst().id).toBe(localFirstAccountId(APP_ID, subject));
  });

  it.each([404, 200] as const)(
    "an encrypting app refuses to restore a key its backend can't locate (%i, no app id), and keeps its store",
    async (status) => {
      nativeFactory();
      const accounts = store();
      backend(() => Response.json({ appId: APP_ID }));
      await createAccountManager({ serverUrl: SERVER, store: accounts }, { encrypts: true });
      // A device founded under the app id; its backend now names none
      // (a misrouted proxy, or a backend from before the route).
      const manager = await createAccountManager(
        { serverUrl: SERVER, store: accounts },
        { encrypts: true },
      );
      manager.createLocalFirst();
      await vi.waitFor(async () => expect(await accounts.read()).not.toBeNull());
      backend(() => (status === 404 ? new Response("Not found", { status }) : Response.json({})));
      const before = await accounts.read();
      const backup = formatAuthSecret(new Uint8Array(32).fill(3));
      await expect(primeRestoredFounding(manager, backup)).rejects.toMatchObject({
        code: "device_account_restore_needs_backend",
      });
      expect(await accounts.read()).toBe(before);
    },
  );

  it("asks where a restored key was founded with a plain-text POST of its proof, no credentials", async () => {
    nativeFactory();
    const calls: Array<{ url: string; init?: RequestInit }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        calls.push({ url: String(input), init });
        return init?.method === "POST"
          ? Response.json({ appId: APP_ID, founded: "endpoint" })
          : Response.json({ appId: APP_ID });
      }),
    );
    const manager = await createAccountManager(
      { serverUrl: SERVER, store: store(), bearer: async () => "app-token" },
      { encrypts: true },
    );
    const backup = formatAuthSecret(new Uint8Array(32).fill(5));
    await primeRestoredFounding(manager, backup);
    const lookup = calls.find((call) => call.init?.method === "POST")!;
    expect(lookup.url).toBe(`${clientRegistryUrl({ serverUrl: SERVER })}/founding`);
    const headers = new Headers(lookup.init!.headers);
    expect([...headers.keys()]).toEqual(["content-type"]);
    expect(headers.get("content-type")).toBe("text/plain");
    expect(lookup.init!.credentials).toBe("omit");
    // The body is the key's own proof, as text: a token for the endpoint.
    expect(typeof lookup.init!.body).toBe("string");
    expect(lookup.init!.body).toBe(jwt);
    // Founded under the endpoint: the restore opens that account.
    expect(manager.restoreLocalFirst(backup).id).toBe(
      localFirstAccountId(clientScope({ serverUrl: SERVER }), subject),
    );
  });

  it("a backend sign-in on a device that hasn't learned the app id learns it first, and encrypts under it", async () => {
    const native = nativeFactory();
    const order: string[] = [];
    let online = false;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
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
      }),
    );
    // Started while its backend couldn't answer: it knows no app id yet.
    const manager = await createAccountManager({
      serverUrl: SERVER,
      store: store(),
      bearer: async () => "app-token",
    });
    online = true;
    const user = await manager.loginWithBackend();
    expect(order.lastIndexOf("founding")).toBeLessThan(order.indexOf("backend-sign-in"));
    const db = await createDb({
      serverUrl: SERVER,
      account: user,
      bearer: async () => "app-token",
    } as never);
    const request = JSON.parse(native.beginAccountSession.mock.calls[0]![0]);
    // Its encryption domain: the app id, as on the web and Node. It states
    // no founding of its own on the socket (the relay keeps it for keys only).
    expect(request).toMatchObject({ bearer: "app-token", founding: APP_ID });
    expect(request).not.toHaveProperty("jwt");
    await db.shutdown();
  });

  it("an app that doesn't encrypt founds under the endpoint when the backend can't answer", async () => {
    nativeFactory();
    const fetch = backend(() => new Response("core unavailable", { status: 503 }));
    const config = { serverUrl: SERVER, store: store() };
    const manager = await createAccountManager(config);
    expect(fetch).toHaveBeenCalledTimes(1);
    expect(manager.createLocalFirst().id).toBe(localFirstAccountId(clientScope(config), subject));
  });
});

it("a native build from another Jazz version fails with a typed error naming both versions", async () => {
  const mismatch = Object.assign(new Error("Jazz native relay ABI 6 is incompatible"), {
    name: "NativeRelayAbiMismatchError",
    code: "native-relay-abi-mismatch",
    nativeAbi: 6,
    javascriptAbi: { minimum: 8, maximum: 8 },
  });
  mocks.install.mockImplementation(() => {
    throw mismatch;
  });
  const opening = createAccountManager({
    serverUrl: "https://app.example.com/jazz",
    store: store(),
  });
  await expect(opening).rejects.toBeInstanceOf(NativeRelayVersionMismatchError);
  await expect(opening).rejects.toMatchObject({
    code: "native-relay-version-mismatch",
    nativeAbi: 6,
    javascriptAbi: { minimum: 8, maximum: 8 },
    cause: mismatch,
    message: expect.stringMatching(/speaks ABI 6, and this jazz-tools needs ABI 8\.\.=8/),
  });
  mocks.install.mockReset();
});
