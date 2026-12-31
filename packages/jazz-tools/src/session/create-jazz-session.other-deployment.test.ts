import { afterEach, describe, expect, it, vi } from "vitest";
import { AccountManager, type AccountHandle } from "../accounts/state.js";
import { startJazzClient } from "../client/index.js";
import { createDb as createLocalFirstDb } from "../runtime/default-create-db.js";
import type { Db } from "../runtime/db.js";
import { memoryPrivateStore } from "../encryption/index.js";
import { EncryptionNeedsLocalFirstError } from "../runtime/encryption-needs-local-first.js";
import { localFirstUnavailableOf } from "../runtime/local-first-unavailable.js";
import { isThinDb, type LocalFirstLoader } from "../runtime/local-first-upgrade.js";
import {
  isStoreHeldByAnotherTabError,
  storeHeldByAnotherWorkerError,
} from "../runtime/store-held-by-another-tab-error.js";
import {
  cleanUpTestApp,
  memoryTestAccountStore as memoryStore,
  startTestJazz,
  testApp,
  type TestJazz,
} from "../testing/index.js";
import {
  serveThinTestApp,
  thinHandleApp,
  thinHandlePermissions,
} from "../../tests/fixtures/thin-session.js";
import { openBrowserSessionCore, type BrowserJazzSession } from "./create-jazz-session.js";
import { ownJazzSession } from "./jazz-session.js";
import { createJazzSessionOwner } from "./state.js";

// A deploy changed the address of the worker file while a tab of the earlier
// deployment is open: its worker holds the account's local store, and this
// tab's worker can't open it until that tab closes.
//
//   earlier tab ──► its worker ──► store
//   this tab ──► worker at the new address ──► "busy" … released ──► store

const app = testApp({ tables: { notes: { columns: { text: "string" } } } });
const permissions = {
  format: 1,
  tables: { notes: { read: "$createdBy = session.user", insert: "true" } },
};

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  vi.useRealTimers();
  await cleanUpTestApp(cleanups);
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

/** The earlier tab's hold on the store, and a loader whose client needs that store. */
function earlierTab({ holds = true } = {}) {
  const tab = {
    holds,
    /** Starts refused although the store had looked free. */
    refuseNext: 0,
    attempts: 0,
    /** How often a tab asked whether the store is free. */
    asked: 0,
    loader: (async () => ({
      createClient: async (...args: Parameters<typeof createLocalFirstDb>) => {
        tab.attempts++;
        if (tab.holds || tab.refuseNext > 0) {
          if (!tab.holds) tab.refuseNext--;
          throw storeHeldByAnotherWorkerError("synthetic busy", async () => {
            tab.asked++;
            return !tab.holds;
          });
        }
        return createLocalFirstDb(...args);
      },
    })) as LocalFirstLoader,
  };
  return tab;
}

function memoryLocalStorage() {
  const values = new Map<string, string>();
  return {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => void values.set(key, value),
    removeItem: (key: string) => void values.delete(key),
  };
}

async function startServer(): Promise<TestJazz> {
  const server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true } });
  cleanups.push(() => server.stop());
  return server;
}

async function open(
  server: TestJazz,
  client: LocalFirstLoader,
  options: { store?: ReturnType<typeof memoryStore>; localFirst?: "now" } = {},
): Promise<BrowserJazzSession> {
  const session = await openBrowserSessionCore({
    scope: server.appId,
    serverUrl: server.url,
    initial: "device",
    driver: { type: "memory" },
    client,
    ...options,
    store: options.store ?? memoryStore(),
  });
  cleanups.push(() => session.close());
  return session;
}

const db = (session: BrowserJazzSession): Db => session.getSnapshot().client!.db;
const unavailable = (session: BrowserJazzSession) =>
  localFirstUnavailableOf(session.getSnapshot().client!);
const texts = (rows: { text: string }[]) => rows.map((row) => row.text).sort();

describe("a tab beside one of an earlier deployment", () => {
  it("starts thin, says why, and moves to the local store once the other tab closes", async () => {
    vi.stubGlobal("localStorage", memoryLocalStorage());
    const warned = vi.spyOn(console, "warn").mockImplementation(() => {});
    const server = await startServer();
    const store = memoryStore();
    const other = earlierTab({ holds: false });
    // This browser opened the account local-first before.
    const before = await open(server, other.loader, { store });
    await expect.poll(() => isThinDb(db(before)), { timeout: 10_000 }).toBe(false);
    await db(before).insert(app.notes, { text: "before" }).wait({ tier: "global" });
    await before.close();

    other.holds = true;
    const session = await open(server, other.loader, { store });
    const kept = db(session);
    expect(session.getSnapshot().status).toBe("ready");
    expect(isThinDb(kept)).toBe(true);
    expect(isStoreHeldByAnotherTabError(unavailable(session)?.error)).toBe(true);
    expect(String(warned.mock.calls[0]?.[0])).toMatch(/starting thin/);

    const seen: string[][] = [];
    const errors: Error[] = [];
    kept.subscribe(app.notes, {
      onUpdate: (rows) => seen.push(texts(rows)),
      onError: (error) => errors.push(error),
    });
    await expect.poll(() => seen.at(-1), { timeout: 10_000 }).toEqual(["before"]);

    // Writes before, during and after the move, none of them awaited.
    const attempts = other.attempts;
    const writes: Promise<unknown>[] = [];
    const written = ["before"];
    const write = () => {
      const text = `note ${String(written.length).padStart(3, "0")}`;
      written.push(text);
      writes.push(kept.insert(app.notes, { text }).wait({ tier: "global" }));
    };
    const writing = setInterval(write, 40);
    try {
      await expect.poll(() => written.length, { timeout: 10_000 }).toBeGreaterThan(10);
      other.holds = false;
      await expect.poll(() => isThinDb(kept), { timeout: 15_000 }).toBe(false);
      const atMove = written.length;
      await expect.poll(() => written.length, { timeout: 10_000 }).toBeGreaterThan(atMove + 5);
    } finally {
      clearInterval(writing);
    }
    await Promise.all(writes);
    // It asked whether the store is free instead of trying to open it.
    expect(other.attempts).toBeLessThanOrEqual(attempts + 2);

    await expect.poll(() => seen.at(-1), { timeout: 10_000 }).toEqual(written);
    expect(texts(await kept.all(app.notes, { tier: "remote" }))).toEqual(written);
    // No list came without a row that an earlier one had, or with one twice.
    for (const [index, rows] of seen.entries()) {
      expect(new Set(rows).size).toBe(rows.length);
      expect(rows).toEqual(expect.arrayContaining(seen[index - 1] ?? []));
    }
    expect(errors).toEqual([]);
    expect(session.getSnapshot().status).toBe("ready");
    expect(unavailable(session)).toBeUndefined();
    expect(db(session)).toBe(kept);
  }, 60_000);

  it("tries again when another tab took the store first", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const server = await startServer();
    const other = earlierTab();
    const session = await open(server, other.loader);
    await expect.poll(() => other.attempts, { timeout: 10_000 }).toBeGreaterThan(0);
    other.refuseNext = 1;
    other.holds = false;
    await expect.poll(() => isThinDb(db(session)), { timeout: 20_000 }).toBe(false);
  }, 60_000);

  it('with localFirst: "now" waits a few seconds, then rejects with the reason', async () => {
    const server = await startServer();
    const other = earlierTab();
    const store = memoryStore();
    const started = Date.now();
    const failure = await open(server, other.loader, { store, localFirst: "now" }).catch(
      (error: unknown) => error,
    );
    expect(isStoreHeldByAnotherTabError(failure)).toBe(true);
    expect(Date.now() - started).toBeGreaterThan(3_000);

    // The other tab closes while a second call waits.
    setTimeout(() => (other.holds = false), 500);
    const session = await open(server, other.loader, { store, localFirst: "now" });
    expect(session.getSnapshot().status).toBe("ready");
    expect(isThinDb(db(session))).toBe(false);
  }, 60_000);

  it('a started session with localFirst: "now" shows the reason, and starts by itself later', async () => {
    const other = earlierTab();
    const session = startJazzClient({
      serverUrl: null,
      store: memoryStore(),
      driver: { type: "memory" },
      client: other.loader,
    });
    cleanups.push(() => session.close());
    await expect.poll(() => session.getSnapshot().status, { timeout: 15_000 }).toBe("error");
    expect(isStoreHeldByAnotherTabError(session.getSnapshot().error)).toBe(true);
    other.holds = false;
    await expect.poll(() => session.getSnapshot().status, { timeout: 15_000 }).toBe("ready");
  }, 60_000);

  it("a session closed meanwhile stays closed", async () => {
    const other = earlierTab();
    const session = startJazzClient({
      serverUrl: null,
      store: memoryStore(),
      driver: { type: "memory" },
      client: other.loader,
    });
    await expect.poll(() => session.getSnapshot().status, { timeout: 15_000 }).toBe("error");
    const { attempts } = other;
    await session.close();
    other.holds = false;
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    expect(session.getSnapshot().status).toBe("closed");
    expect(other.attempts).toBe(attempts);
  }, 60_000);

  it("leaves a failed account action to the user", async () => {
    const local = { id: "local", identity: { issuer: "urn:jazz:local-first", subject: "local" } };
    const account = local as AccountHandle;
    const other = { holds: false };
    let links = 0;
    const accounts = new AccountManager({
      createLocalFirst: () => account,
      restoreLocalFirst: () => account,
      logout() {},
      loginWithBackend: async () => account,
      async linkWithBackend() {
        links++;
        // Another deployment's tab takes the store before this one reopens it.
        other.holds = true;
        throw new Error("offline");
      },
    });
    const session = ownJazzSession({}, () =>
      createJazzSessionOwner({
        accounts,
        initial: "local-first",
        async openClient() {
          if (other.holds)
            throw storeHeldByAnotherWorkerError("synthetic busy", async () => !other.holds);
          return { async shutdown() {} };
        },
      }),
    );
    cleanups.push(() => session.close());
    await expect.poll(() => session.getSnapshot().status).toBe("ready");

    await expect(session.linkDeviceAccount()).rejects.toThrow();
    expect(session.getSnapshot()).toMatchObject({ status: "error", recovery: "action" });
    expect(isStoreHeldByAnotherTabError(session.getSnapshot().error)).toBe(true);
    other.holds = false;
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    expect(links).toBe(1);
    expect(session.getSnapshot().status).toBe("error");
  }, 60_000);

  it("a thin session that signs out stops asking for the store", async () => {
    vi.spyOn(console, "warn").mockImplementation(() => {});
    const server = await startServer();
    const other = earlierTab();
    const session = await open(server, other.loader);
    await expect.poll(() => other.asked, { timeout: 10_000 }).toBeGreaterThan(0);
    await session.logout();
    await new Promise((resolve) => setTimeout(resolve, 1_100));
    const { asked } = other;
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    expect(other.asked).toBe(asked);
  }, 60_000);

  describe("in an app with encrypted columns", () => {
    async function openEncrypted(client: LocalFirstLoader) {
      const host = await serveThinTestApp(thinHandleApp, thinHandlePermissions as never, cleanups);
      const session = await openBrowserSessionCore({
        scope: host.jazz.appId,
        serverUrl: host.serverUrl,
        store: memoryStore(),
        initial: "device",
        driver: { type: "memory" },
        encryption: { app: thinHandleApp, store: memoryPrivateStore() },
        client,
      } as never);
      cleanups.push(() => session.close());
      return session;
    }

    it("reads and live queries wait for the store", async () => {
      vi.spyOn(console, "warn").mockImplementation(() => {});
      const other = earlierTab();
      const kept = db(await openEncrypted(other.loader));
      const seen: unknown[][] = [];
      const errors: Error[] = [];
      kept.subscribe(thinHandleApp.tasks, {
        onUpdate: (rows) => seen.push(rows),
        onError: (error) => errors.push(error),
      });
      const read = kept.all(thinHandleApp.tasks);
      let answered = false;
      void read.then(
        () => (answered = true),
        () => (answered = true),
      );
      await new Promise((resolve) => setTimeout(resolve, 2_500));
      expect(answered).toBe(false);
      other.holds = false;
      expect(await read).toEqual([]);
      await expect.poll(() => seen.at(-1), { timeout: 20_000 }).toEqual([]);
      expect(errors).toEqual([]);
    }, 60_000);

    it("a read ends after 30 seconds, and names the other tab as the cause", async () => {
      vi.spyOn(console, "warn").mockImplementation(() => {});
      const other = earlierTab();
      const kept = db(await openEncrypted(other.loader));
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
      const read = kept.all(thinHandleApp.tasks).catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(31_000);
      vi.useRealTimers();
      const failure = (await read) as EncryptionNeedsLocalFirstError;
      expect(failure).toBeInstanceOf(EncryptionNeedsLocalFirstError);
      expect(failure.reason).toBe("timeout");
      expect(isStoreHeldByAnotherTabError(failure.cause)).toBe(true);
    }, 60_000);
  });
});
