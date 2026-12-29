import { afterEach, expect, it, vi } from "vitest";
import { openBrowserSessionCore as createJazzClient } from "../../src/session/create-jazz-session.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { resolveDefaultPersistentDbName } from "../../src/runtime/db.js";
import { isThinDb } from "../../src/runtime/local-first-upgrade.js";
import { browserPrivateStore } from "../../src/encryption/browser-store.js";
import { encryptionStoreScope } from "../../src/encryption/store-scope.js";
import { app as encryptedApp } from "../fixtures/encrypted/jazz.generated.js";
import { sleep, uniqueDbName, waitForCondition, withTimeout } from "./support.js";
import { vfsPages, vfsPath } from "./idb-vfs.js";
import { openSessionTab } from "./session-tab.js";
import {
  sessionTabApp as app,
  sessionTabPermissions as permissions,
} from "./session-tab-schema.js";
import {
  createJazzServerTransportControl,
  deploy,
  getJazzServerInfo,
  jazzAppFetch,
  jazzAppVisitor,
  startJazzApp,
} from "./testing-server.js";

// Signing out offline in a real browser, after the background upgrade to
// local-first: `signing-out` until the writes upload, or, with
// `signOut({ discardUnsynced: true })`, a wipe by account, under the store's
// Web Lock, in IndexedDB and localStorage.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(() => {});
  vi.restoreAllMocks();
});

async function visitorAt(name: string) {
  const { appId, serverUrl: coreUrl, adminSecret } = await getJazzServerInfo(uniqueDbName(name));
  await deploy({ appId, serverUrl: coreUrl, adminSecret, app, permissions });
  const backend = await startJazzApp(
    { appId, serverUrl: coreUrl, adminSecret },
    { schema: app, permissions },
  );
  const url = await jazzAppVisitor(backend);
  const pageFetch = globalThis.fetch;
  globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) => {
    const target = input instanceof Request ? input.url : String(input);
    return target.startsWith(new URL(url).origin)
      ? jazzAppFetch(input, init)
      : pageFetch(input, init);
  }) as typeof fetch;
  cleanups.push(async () => {
    globalThis.fetch = pageFetch;
  });
  return url;
}

/** A page load with a device account, waiting for its local-first client if it signs in. */
async function load(url: string) {
  const session = await createJazzClient({
    serverUrl: url,
    fetch: jazzAppFetch,
    initial: "device",
    client: async () => ({ createClient: createLocalFirstDb }),
  });
  cleanups.push(() => session.close());
  if (session.getSnapshot().status === "ready") await localFirst(session);
  return session;
}
type Session = Awaited<ReturnType<typeof load>>;
const localFirst = (session: Session) =>
  waitForCondition(
    async () => {
      const client = session.getSnapshot().client;
      return !!client && !isThinDb(client.db);
    },
    30_000,
    "The session should upgrade to local-first",
  );

type Cut = "down" | "stalled" | "disconnected";
/** A visitor whose connection can go away, stall without closing, or be closed by the app. */
async function network(name: string) {
  const front = new URL(await visitorAt(name));
  const proxy = await createJazzServerTransportControl(front.origin);
  cleanups.push(() => proxy.stop());
  return {
    url: front.href.replace(front.origin, new URL(proxy.url).origin),
    async cut(session: Session, how: Cut) {
      if (how === "stalled") await proxy.block();
      else if (how === "disconnected") await session.getSnapshot().client!.db.disconnect();
      else await proxy.down();
    },
    down: () => proxy.down(),
    restore: () => proxy.up(),
  };
}

/** A row the server has and, once `cut`, one it never got. Both are in IndexedDB. */
async function writeSyncedAndOffline(session: Session, cut: () => Promise<unknown>) {
  const db = session.getSnapshot().client!.db;
  const path = await vfsPath(resolveDefaultPersistentDbName(db.getConfig()));
  await db.insert(app.tasks, { title: "synced-row" }).wait({ tier: "global" });
  await cut();
  await db.insert(app.tasks, { title: "offline-row" }).wait({ tier: "local" });
  await waitForCondition(
    async () => (await vfsPages(path, "offline-row")).holding > 0,
    15_000,
    "The offline row should reach IndexedDB",
  );
  return path;
}

const pendingEntries = () =>
  Object.keys(localStorage).filter((key) => key.startsWith("jazz-discard-pending-v1:"));

it.each([
  ["ready", "down"],
  ["signing-out", "down"],
  ["a sign-out still waiting", "stalled"],
  ["a sign-out still waiting", "disconnected"],
] as const)(
  "wipes the account's store and key, and lets another account in (from %s, %s)",
  async (from, how) => {
    const net = await network("discard-one-tab");
    const session = await load(net.url);
    const account = session.getSnapshot().account!.id;
    const path = await writeSyncedAndOffline(session, () => net.cut(session, how));
    let waiting: Promise<void> | undefined;
    if (from === "signing-out") {
      await session.logout();
      expect(session.getSnapshot()).toMatchObject({ status: "signing-out" });
    } else if (from !== "ready") {
      waiting = session.logout();
      await sleep(1_000);
      expect(session.getSnapshot()).toMatchObject({ status: "transitioning" });
    }
    // Waiting to upload: nothing is lost yet.
    expect((await vfsPages(path, "offline-row")).holding).toBeGreaterThan(0);
    await withTimeout(
      session.logout({ discardUnsynced: true }),
      5_000,
      "The discard should not wait for the connection",
    );
    await waiting;
    expect(session.getSnapshot().status).toBe("signed-out");
    expect(session.getSnapshot().error).toBeUndefined();
    expect(await vfsPages(path, "offline-row")).toEqual({ pages: 0, holding: 0 });
    expect(session.keptLocalFirstKey()).toBeUndefined();
    expect(pendingEntries()).toEqual([]);
    await session.createLocalFirst();
    expect(session.getSnapshot().status).toBe("ready");
    expect(session.getSnapshot().account!.id).not.toBe(account);
  },
  90_000,
);

/** Signed out of `session`, wait until another account reads both rows: the server has them. */
async function serverHasBothRows(session: Session) {
  await session.createLocalFirst();
  await localFirst(session);
  // Every task is public here.
  await waitForCondition(
    async () => {
      const rows = await session.getSnapshot().client!.db.all(app.tasks);
      return (
        rows
          .map((row) => row.title)
          .sort()
          .join() === "offline-row,synced-row"
      );
    },
    20_000,
    "The server should have both rows",
  );
}
const becomesSignedOut = (session: Session) =>
  waitForCondition(
    async () => session.getSnapshot().status === "signed-out",
    45_000,
    "The sign-out should finish once the writes uploaded",
  );

it("lets no one else sign in after an offline sign-out until its writes upload, once the server is back", async () => {
  const net = await network("sign-out-offline");
  const session = await load(net.url);
  await writeSyncedAndOffline(session, net.down);
  await session.logout();
  expect(session.getSnapshot().status).toBe("signing-out");
  await expect(session.createLocalFirst()).rejects.toMatchObject({ reason: "signing-out" });
  await net.restore();
  await becomesSignedOut(session);
  await serverHasBothRows(session);
}, 120_000);

it("signs out at once with nothing to upload, though the server is known to be down", async () => {
  const net = await network("sign-out-nothing");
  const session = await load(net.url);
  const { db } = session.getSnapshot().client!;
  await db.insert(app.tasks, { title: "synced-row" }).wait({ tier: "global" });
  await net.down();
  await waitForCondition(
    async () => db.getSyncStatus().link.state === "offline",
    40_000,
    "The client should notice the outage",
  );
  await withTimeout(session.logout(), 5_000, "The sign-out should not wait for the server");
  expect(session.getSnapshot().status).toBe("signed-out");
  expect(session.getSnapshot().error).toBeUndefined();
}, 90_000);

it("is signed-out after a reload while signing-out: the write stays, and uploads when that account signs in again", async () => {
  const net = await network("sign-out-reload");
  const tab = await openSessionTab("sign-out-reload", net.url);
  cleanups.push(() => tab.close());
  await tab.insert("synced-row");
  await net.down();
  await tab.insertLocally("offline-row");
  await tab.signOut();
  expect((await tab.state()).status).toBe("signing-out");
  // The page goes away without closing its session, as a reload does.
  await tab.crash();
  const session = await load(net.url);
  expect(session.getSnapshot().status).toBe("signed-out");
  await net.restore();
  await session.reopenLocalFirst();
  await localFirst(session);
  const { db } = session.getSnapshot().client!;
  expect((await db.all(app.tasks)).map((row) => row.title).sort()).toEqual([
    "offline-row",
    "synced-row",
  ]);
  await waitForCondition(
    async () => (await db.storePendingUploads()) === 0,
    30_000,
    "The write should upload",
  );
  await session.logout();
  await becomesSignedOut(session);
  await serverHasBothRows(session);
}, 120_000);

it.each(["stays", "goes away"] as const)(
  "leaves the user's other tab signed in, and uploads, when the tab that signed out offline %s",
  async (fate) => {
    const net = await network("sign-out-tabs");
    const session = await load(net.url);
    const { db } = session.getSnapshot().client!;
    await db.all(app.tasks);
    const tab = await openSessionTab("sign-out-tabs", net.url);
    cleanups.push(() => tab.close());
    await tab.insert("synced-row");
    await net.down();
    await tab.insertLocally("offline-row");
    await tab.signOut();
    expect((await tab.state()).status).toBe("signing-out");
    // This tab goes on, with the write.
    expect(session.getSnapshot().status).toBe("ready");
    expect((await db.all(app.tasks)).map((row) => row.title)).toContain("offline-row");
    if (fate === "goes away") await tab.crash();
    await net.restore();
    if (fate === "stays")
      await waitForCondition(
        async () => (await tab.state()).status === "signed-out",
        45_000,
        "The tab's sign-out should finish",
      );
    await waitForCondition(
      async () =>
        db.getSyncStatus().link.state === "connected" && (await db.storePendingUploads()) === 0,
      45_000,
      "The write should upload",
    );
    expect(session.getSnapshot().status).toBe("ready");
    await session.logout();
    await becomesSignedOut(session);
    await serverHasBothRows(session);
  },
  150_000,
);

it("waits for another tab, and a reload finishes the wipe once that tab is gone", async () => {
  const url = await visitorAt("discard-tabs");
  const session = await load(url);
  const account = session.getSnapshot().account!.id;
  const other = await openSessionTab("discard-tabs", url);
  cleanups.push(() => other.close());
  expect((await other.state()).account).toBe(account);
  const path = await writeSyncedAndOffline(session, () =>
    session.getSnapshot().client!.db.disconnect(),
  );
  await session.logout({ discardUnsynced: true });
  expect(session.getSnapshot()).toMatchObject({ status: "signed-out", recovery: "action" });
  expect(session.getSnapshot().error?.message).toContain("another tab");
  // The other tab goes on, with its data.
  expect((await vfsPages(path, "offline-row")).holding).toBeGreaterThan(0);
  expect(pendingEntries()).toHaveLength(1);
  await expect(session.retry()).rejects.toThrow("another tab");
  await session.close();
  await other.crash();
  // Each page load tries once. The crashed tab's worker lets go of the store
  // a moment after the tab, so the first load may still find it held.
  await waitForCondition(
    async () => {
      const reloaded = await load(url);
      expect(reloaded.getSnapshot().status).toBe("signed-out");
      await sleep(1_000);
      const wiped = pendingEntries().length === 0;
      if (wiped) expect(reloaded.keptLocalFirstKey()).toBeUndefined();
      await reloaded.close();
      return wiped;
    },
    30_000,
    "A later page load should finish the wipe",
  );
  expect(await vfsPages(path, "offline-row")).toEqual({ pages: 0, holding: 0 });
}, 120_000);

it("wipes a device-only account's encryption keys with its store", async () => {
  const scope = uniqueDbName("discard-keys");
  const session = await createJazzClient({
    serverUrl: null,
    scope,
    env: "test",
    encryption: { app: encryptedApp },
    client: async () => ({ createClient: createLocalFirstDb }),
  });
  cleanups.push(() => session.close());
  const { account, client } = session.getSnapshot();
  const path = await vfsPath(resolveDefaultPersistentDbName(client!.db.getConfig()));
  await client!.db.encryption.deviceId();
  const keys = encryptionStoreScope(scope, "test", account!.id);
  const store = browserPrivateStore();
  expect(await store.list(keys)).toContain("device");
  await waitForCondition(
    async () => (await vfsPages(path, "x")).pages > 0,
    15_000,
    "The store should reach IndexedDB",
  );
  await session.logout({ discardUnsynced: true });
  expect(session.getSnapshot().status).toBe("signed-out");
  expect(session.getSnapshot().error).toBeUndefined();
  expect(await store.list(keys)).toEqual([]);
  expect((await vfsPages(path, "x")).pages).toBe(0);
}, 60_000);
