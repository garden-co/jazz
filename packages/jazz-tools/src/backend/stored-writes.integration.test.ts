import { randomUUID } from "node:crypto";
import { mkdtemp, readdir, rename, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  deploy,
  startLocalJazzServer,
  startTestJazz,
  testApp,
  testPermissions,
  type TestJazz,
} from "../testing/index.js";
import { WriteWaitTimeoutError } from "../runtime/client.js";
import { app as encryptedApp } from "../../tests/fixtures/encrypted/jazz.generated.js";
import encryptedRules from "../../tests/fixtures/encrypted/jazz.permissions.json";
import {
  cleanUpTestApp,
  memoryTestAccountStore,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
} from "../testing/encrypted-app.js";
import { storedBytes } from "../testing/stored-bytes.js";
import { createJazzClient, memoryPrivateStore } from "./index.js";

const allowed = { read: "true", insert: "true", update: "true", delete: "true" };
const v1 = { notes: { columns: { title: "string" } } };
const v2 = { ...v1, tags: { columns: { name: "string" } } };
const v3 = { ...v2, links: { columns: { url: "string" } } };
const oldApp = testApp({ tables: v1 });
const newApp = testApp({
  tables: v2,
  history: { one: { tables: v1 } },
  migrations: [{ from: "one", createTables: ["tags"] }],
});
const newestApp = testApp({
  tables: v3,
  history: { one: { tables: v1 }, two: { tables: v2 } },
  migrations: [
    { from: "one", to: "two", createTables: ["tags"] },
    { from: "two", createTables: ["links"] },
  ],
});
const oldRules = { format: 1, tables: { notes: allowed } };
const newRules = { format: 1, tables: { notes: allowed, tags: allowed } };
const newestRules = { format: 1, tables: { notes: allowed, tags: allowed, links: allowed } };

type App = typeof oldApp | typeof newApp | typeof newestApp;
type Rules = typeof oldRules | typeof newRules | typeof newestRules;

/**
 * Alice's Node app wrote while it was offline and restarts: what it wrote
 * uploads, and every wait covers it, before the app reads or writes.
 */
describe("writes an earlier run of a Node app left unsent", () => {
  let directory: string;
  let cleanups: Array<() => Promise<unknown>>;
  beforeEach(async () => {
    directory = await mkdtemp(join(tmpdir(), "jazz-stored-writes-"));
    cleanups = [() => rm(directory, { recursive: true, force: true })];
  });
  afterEach(async () => {
    for (const cleanup of cleanups.reverse()) await cleanup();
  });

  const appId = randomUUID();
  let front: TestJazz | undefined;
  let aliceKey: string | undefined;

  async function serve(app: App, permissions: Rules) {
    const settings = { appId, adminSecret: randomUUID(), backendSecret: randomUUID() };
    const core = await startLocalJazzServer({
      ...settings,
      dataDir: join(directory, "server"),
      schema: app,
      permissions,
    });
    cleanups.push(() => core.stop());
    await deploy({ ...settings, serverUrl: core.url, app, permissions });
    front = await startTestJazz({ app, permissions, core });
    cleanups.push(() => front!.stop());
    aliceKey = undefined;
    let deployed = { app, permissions };
    return {
      titles: async () => {
        const backend = await front!.jazz.createClient(deployed);
        try {
          return (await backend.db.all(oldApp.notes, { tier: "remote" }))
            .map((note) => note.title)
            .sort();
        } finally {
          await backend.close();
        }
      },
      deploy: async (next: App, rules: Rules) => {
        await deploy({ ...settings, serverUrl: core.url, app: next, permissions: rules });
        const port = Number(new URL(front!.url).port);
        await front!.stop();
        front = await startTestJazz({ app: next, permissions: rules, core, port });
        deployed = { app: next, permissions: rules };
      },
    };
  }

  async function open(app: App, rules: Rules) {
    const session = await createJazzClient({
      appId,
      serverUrl: front!.url,
      app,
      permissions: testPermissions(app, rules),
      driver: { type: "persistent", dataPath: join(directory, "alice") },
      initial: "device",
    });
    if (aliceKey) await session.restoreDeviceAccount(aliceKey);
    else aliceKey = session.exportDeviceKey();
    const { client, error } = session.getSnapshot();
    if (!client) throw error;
    const close = async () => {
      await client.shutdown({ waitForSync: false });
      await session.close();
    };
    return { session, client, db: client.db, close };
  }

  async function writeOffline(app: App, rules: Rules, title: string) {
    const alice = await open(app, rules);
    await alice.db.disconnect();
    await alice.db.insert((app as typeof oldApp).notes, { title }).wait({ tier: "local" });
    await alice.close();
  }

  it("counts them at once, and waitForSync() uploads them", async () => {
    const server = await serve(oldApp, oldRules);
    await writeOffline(oldApp, oldRules, "unsent");
    const alice = await open(oldApp, oldRules);
    expect(alice.db.getSyncStatus().pendingUploads).toBe(1);
    expect(alice.db.getPendingUploadRows(oldApp.notes)).toHaveLength(1);
    await alice.db.waitForSync({ timeoutMs: 10_000 });
    expect(alice.db.getSyncStatus().pendingUploads).toBe(0);
    expect(await server.titles()).toEqual(["unsent"]);
    await alice.close();
  });

  it("shutdown({ waitForSync: true }) uploads them", async () => {
    const server = await serve(oldApp, oldRules);
    await writeOffline(oldApp, oldRules, "unsent");
    const alice = await open(oldApp, oldRules);
    await alice.client.shutdown({ waitForSync: true });
    expect(await server.titles()).toEqual(["unsent"]);
    await alice.session.close();
  });

  it("uploads them when the app asks nothing", async () => {
    const server = await serve(oldApp, oldRules);
    await writeOffline(oldApp, oldRules, "unsent");
    const alice = await open(oldApp, oldRules);
    await expect.poll(() => server.titles(), { timeout: 10_000 }).toEqual(["unsent"]);
    await alice.close();
  });

  it("waitForSync() doesn't resolve while the server is out of reach", async () => {
    await serve(oldApp, oldRules);
    await writeOffline(oldApp, oldRules, "unsent");
    await front!.stop();
    const alice = await open(oldApp, oldRules);
    await expect(alice.db.waitForSync({ timeoutMs: 300 })).rejects.toThrow(WriteWaitTimeoutError);
    await alice.db.all(oldApp.notes, { tier: "local-first" });
    await expect(alice.db.waitForSync({ timeoutMs: 300 })).rejects.toThrow(WriteWaitTimeoutError);
    expect(alice.db.getSyncStatus().pendingUploads).toBe(1);
    await alice.close();
  });

  it("uploads writes of two schema versions, also under a third", async () => {
    const server = await serve(oldApp, oldRules);
    await writeOffline(oldApp, oldRules, "one");
    await server.deploy(newApp, newRules);
    await writeOffline(newApp, newRules, "two");
    await server.deploy(newestApp, newestRules);
    const alice = await open(newestApp, newestRules);
    await alice.db.waitForSync({ timeoutMs: 10_000 });
    expect(await server.titles()).toEqual(["one", "two"]);
    await alice.close();
  });

  it("names a store it can't open, and still lets Alice sign out and start again", async () => {
    const server = await serve(oldApp, oldRules);
    await writeOffline(oldApp, oldRules, "lost with the store");
    const accounts = join(directory, "alice.accounts");
    const [folder] = await readdir(accounts);
    const store = join(accounts, folder!);
    for (const file of await readdir(store))
      await writeFile(join(store, file), "this is not a database");
    const logged = vi.spyOn(console, "error").mockImplementation(() => {});
    const warned = vi.spyOn(console, "warn").mockImplementation(() => {});
    cleanups.push(async () => vi.restoreAllMocks());

    const alice = await open(oldApp, oldRules);
    const unopened = `can't open this account's store at ${store}`;
    expect(String(logged.mock.calls[0]?.[0])).toContain(unopened);
    expect(alice.db.getSyncStatus().synced).toBe(false);
    await expect(alice.db.waitForSync({ timeoutMs: 10_000 })).rejects.toThrow(unopened);
    await expect(alice.db.all(oldApp.notes)).rejects.toThrow(unopened);
    await expect(alice.client.shutdown({ waitForSync: true })).rejects.toThrow();

    await alice.session.signOut();
    expect(alice.session.getSnapshot().status).toBe("signed-out");
    expect(warned.mock.calls.flat().join(" ")).toContain("couldn't be opened. It stays there");

    await rename(store, join(directory, "damaged"));
    await alice.session.restoreDeviceAccount(aliceKey!);
    const { db } = alice.session.getSnapshot().client!;
    await db.insert(oldApp.notes, { title: "new" }).wait({ tier: "global" });
    await db.waitForSync({ timeoutMs: 10_000 });
    expect(await server.titles()).toEqual(["new"]);
    await alice.session.getSnapshot().client!.shutdown({ waitForSync: false });
    await alice.session.close();
  });

  it("resolves at once where nothing was saved", async () => {
    await serve(oldApp, oldRules);
    const alice = await open(oldApp, oldRules);
    const started = Date.now();
    await alice.db.waitForSync({ timeoutMs: 10_000 });
    expect(Date.now() - started).toBeLessThan(1_000);
    await alice.close();
  });
});

/**
 * Alice wrote an encrypted task offline. While her app runs without the key it
 * was sealed under, the task waits, and every wait says so. Once the key is
 * there it goes up, still sealed, before the app reads or writes.
 */
it("uploads an encrypted write sealed, once its key is on the device", async () => {
  const cleanups: Array<() => Promise<unknown>> = [];
  try {
    const shared = { app: encryptedApp, permissions: encryptedRules };
    const host = await serveEncryptedTestApp(shared, cleanups);
    const directory = await mkdtemp(join(tmpdir(), "jazz-stored-sealed-"));
    cleanups.push(() => rm(directory, { recursive: true, force: true }));
    const dataPath = join(directory, "alice");
    const keys = memoryPrivateStore();
    const first = await openEncryptedTestDevice(
      host,
      { ...shared, dataPath, privateStore: keys },
      cleanups,
    );
    const key = first.session.exportDeviceKey();
    const projectId = randomUUID();
    const self = await first.db.encryption.members.row(
      { table: "projects", id: projectId },
      first.account,
    );
    const project = await first.db.transaction((tx) => {
      tx.insert(encryptedApp.projects, { name: "home", ownerId: first.account }, { id: projectId });
      tx.insert(encryptedApp.__e2ee_members, self);
    });
    await project.wait({ tier: "global" });
    await first.db.disconnect();
    const title = "water the ficus on Thursday";
    await first.db.insert(encryptedApp.tasks, { projectId, title }).wait({ tier: "local" });
    await first.session.getSnapshot().client!.shutdown({ waitForSync: false });
    await first.session.close();

    const second = await openEncryptedTestDevice(
      host,
      { ...shared, key, dataPath, privateStore: memoryPrivateStore(), wait: false },
      cleanups,
    );
    await expect(second.db.waitForSync({ timeoutMs: 1_000 })).rejects.toThrow(
      WriteWaitTimeoutError,
    );
    expect(second.db.getPendingUploadRows(encryptedApp.tasks)).toHaveLength(1);
    await second.session.getSnapshot().client!.shutdown({ waitForSync: false });
    await second.session.close();

    const third = await openEncryptedTestDevice(
      host,
      { ...shared, key, dataPath, privateStore: keys, wait: false },
      cleanups,
    );
    expect(third.db.getPendingUploadRows(encryptedApp.tasks)).toHaveLength(1);
    await third.db.waitForSync({ timeoutMs: 20_000 });
    expect(third.db.getSyncStatus()).toMatchObject({ pendingUploads: 0, rejected: 0 });
    const held = await storedBytes(host.storePath);
    expect(held.includes(projectId.replaceAll("-", ""), 0, "hex")).toBe(true);
    expect(held.includes(title)).toBe(false);
    const tasks = encryptedApp.tasks.where({ projectId });
    await expect
      .poll(async () => (await third.db.all(tasks, { tier: "remote" })).map((task) => task.title), {
        timeout: 20_000,
      })
      .toEqual([title]);
  } finally {
    await cleanUpTestApp(cleanups);
  }
}, 60_000);

/**
 * Alice's encrypted store is damaged. Her account and her keys live in the
 * stores the app passes, not in the folder the error names: with it moved
 * away, her app opens as the same account and reads what she encrypted.
 */
it("keeps an encrypted account and its keys when its damaged store is moved away", async () => {
  const cleanups: Array<() => Promise<unknown>> = [];
  try {
    const shared = { app: encryptedApp, permissions: encryptedRules };
    const host = await serveEncryptedTestApp(shared, cleanups);
    const directory = await mkdtemp(join(tmpdir(), "jazz-damaged-sealed-"));
    cleanups.push(() => rm(directory, { recursive: true, force: true }));
    // No recovery key is given again: these stores hold the only copies.
    const kept = {
      ...shared,
      dataPath: join(directory, "alice"),
      accounts: memoryTestAccountStore(),
      privateStore: memoryPrivateStore(),
    };
    const first = await openEncryptedTestDevice(host, kept, cleanups);
    const projectId = randomUUID();
    const self = await first.db.encryption.members.row(
      { table: "projects", id: projectId },
      first.account,
    );
    const title = "water the ficus on Thursday";
    const written = await first.db.transaction((tx) => {
      tx.insert(encryptedApp.projects, { name: "home", ownerId: first.account }, { id: projectId });
      tx.insert(encryptedApp.__e2ee_members, self);
    });
    await written.wait({ tier: "global" });
    await first.db.insert(encryptedApp.tasks, { projectId, title }).wait({ tier: "global" });
    await first.session.getSnapshot().client!.shutdown({ waitForSync: true });
    await first.session.close();

    const accounts = `${kept.dataPath}.accounts`;
    const [folder] = await readdir(accounts);
    const store = join(accounts, folder!);
    const files = await readdir(store);
    expect(files.filter((file) => !file.startsWith("jazz.sqlite"))).toEqual([]);
    for (const file of files) await writeFile(join(store, file), "this is not a database");
    await expect(openEncryptedTestDevice(host, kept, cleanups)).rejects.toThrow(
      `can't open this account's store at ${store}`,
    );

    await rename(store, join(directory, "damaged"));
    const again = await openEncryptedTestDevice(host, kept, cleanups);
    expect(again.account).toBe(first.account);
    const tasks = encryptedApp.tasks.where({ projectId });
    await expect
      .poll(async () => (await again.db.all(tasks, { tier: "remote" })).map((task) => task.title), {
        timeout: 20_000,
      })
      .toEqual([title]);
    // A new write counts as new, though the moved store numbered its own the same.
    await again.db
      .insert(encryptedApp.tasks, { projectId, title: "next" })
      .wait({ tier: "global" });
    const now = await again.db.all(tasks, { tier: "remote" });
    expect(now.map((task) => task.title).sort()).toEqual(["next", title]);
  } finally {
    await cleanUpTestApp(cleanups);
  }
}, 60_000);
