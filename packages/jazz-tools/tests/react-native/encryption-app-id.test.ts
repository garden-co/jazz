import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import type { AccountStore } from "../../src/accounts/persistence.js";
import { localFirstAccountId } from "../../src/accounts/local-first.js";
import { memoryPrivateStore } from "../../src/encryption/index.js";
import { createJazzClient } from "../../src/react-native/create-jazz-session.js";
import { endpointScope } from "../../src/runtime/client-scope.js";
import { startTestJazz } from "../../src/testing/index.js";
import { openEncryptedTestDevice } from "../../src/testing/encrypted-app.js";
import { app } from "../fixtures/encrypted/jazz.generated.js";
import permissions from "../fixtures/encrypted/jazz.permissions.json";
import { createPlatformHost, installPlatformHost } from "./native-platform.js";

// A React Native app names no app: it syncs with its endpoint, its backend's
// `createJazz` mount. Before it learned its app's id from that backend, it
// used the endpoint as its device account's namespace and its end-to-end
// encryption domain, so an encrypting core refused its device account and it
// shared no keys with the app's Node and browser clients, which use the app's
// id. These tests open an RN client with no `scope` (the old workaround) and
// share one encrypted space with a Node client.

const cleanups: Array<() => unknown | Promise<unknown>> = [];

afterEach(async () => {
  const errors: unknown[] = [];
  for (const cleanup of cleanups.splice(0).reverse()) {
    try {
      await cleanup();
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length)
    throw new AggregateError(errors, "React Native app-id encryption cleanup failed");
});

async function installPlatform(): Promise<AccountStore> {
  const directory = await mkdtemp(join(tmpdir(), "jazz-rn-encryption-app-id-"));
  cleanups.push(() => rm(directory, { recursive: true, force: true }));
  const platform = createPlatformHost(directory);
  cleanups.push(() => {
    platform.close();
  });
  installPlatformHost(platform);
  let stored: string | null = null;
  return {
    async read() {
      return stored;
    },
    async update(transform) {
      stored = transform(stored);
    },
  };
}

/** The app's backend, its encrypting core, and an RN client of it with no `scope`. */
async function open() {
  const backend = await startTestJazz({ app, permissions, coreOptions: { appId: randomUUID() } });
  cleanups.push(() => backend.stop());
  const accountStore = await installPlatform();
  const session = await createJazzClient({
    serverUrl: backend.url,
    initial: "device",
    store: accountStore,
    encryption: { app, store: memoryPrivateStore() },
  });
  cleanups.push(() => session.close());
  const db = session.db;
  // The device account an encrypting core admits: founded under the app id
  // its backend named, not the endpoint.
  await expect(db.encryption.ready({ timeoutMs: 30_000 })).resolves.toBe("active");
  const user = session.getSnapshot().user!;
  expect(user.accountId).toBe(localFirstAccountId(backend.appId, user.identity!.subject));
  const nodeCleanups: Array<() => Promise<unknown>> = [];
  cleanups.push(async () => {
    while (nodeCleanups.length) await nodeCleanups.pop()!().catch(() => undefined);
  });
  const node = await openEncryptedTestDevice(
    { serverUrl: backend.url, jazz: backend.jazz },
    { app, permissions },
    nodeCleanups,
  );
  expect(node.account).not.toBe(user.accountId);
  return { db, account: user.accountId, node };
}

async function titles(db: any, project: string): Promise<string[]> {
  const rows = (await db.all(app.tasks.where({ projectId: project }), {
    tier: "remote",
  })) as Array<{ title: string }>;
  return rows.map((row) => row.title).sort();
}

it("an RN client with no scope founds under the app id and shares a Node client's encrypted space, both ways", async () => {
  const { db, account, node } = await open();

  // Node makes the space and adds the RN device; the RN device reads Node's row.
  const project = randomUUID();
  const self = await node.db.encryption.members.row(
    { table: "projects", id: project },
    node.account,
  );
  const created = await node.db.transaction((tx) => {
    tx.insert(app.projects, { name: "shared", ownerId: node.account }, { id: project });
    tx.insert(app.__e2ee_members, self);
  });
  await created.wait({ tier: "global" });
  const member = await node.db.encryption.members.row({ table: "projects", id: project }, account);
  await node.db.insert(app.__e2ee_members, member).wait({ tier: "global" });
  await node.db.insert(app.tasks, { projectId: project, title: "from node" }).wait({
    tier: "global",
  });
  // A failed pass fails here, not later as a timeout of the read.
  expect(await node.db.encryption.keys.deliver()).toMatchObject({ failed: 0 });
  await expect
    .poll(() => titles(db, project), { timeout: 40_000, interval: 250 })
    .toContain("from node");

  // The RN device writes in the same space; Node reads it.
  await db.insert(app.tasks, { projectId: project, title: "from react native" }).wait({
    tier: "global",
  });
  // A failed pass fails here, not later as a timeout of the read.
  expect(await db.encryption.keys.deliver()).toMatchObject({ failed: 0 });
  await expect
    .poll(() => titles(node.db, project), { timeout: 40_000, interval: 250 })
    .toEqual(["from node", "from react native"]);
}, 120_000);

it("the RN client's own space opens for a Node member it adds", async () => {
  const { db, account, node } = await open();

  const project = randomUUID();
  const self = await db.encryption.members.row({ table: "projects", id: project }, account);
  const member = await db.encryption.members.row({ table: "projects", id: project }, node.account);
  const created = await db.transaction((tx) => {
    tx.insert(app.projects, { name: "react native's", ownerId: account }, { id: project });
    tx.insert(app.__e2ee_members, self);
    tx.insert(app.__e2ee_members, member);
  });
  await created.wait({ tier: "global" });
  await db.insert(app.tasks, { projectId: project, title: "react native secret" }).wait({
    tier: "global",
  });
  // A failed pass fails here, not later as a timeout of the read.
  expect(await db.encryption.keys.deliver()).toMatchObject({ failed: 0 });
  await expect
    .poll(() => titles(node.db, project), { timeout: 40_000, interval: 250 })
    .toEqual(["react native secret"]);
}, 120_000);

it("ready() fails at once with the server's reason when an encrypting core refuses the device account", async () => {
  const backend = await startTestJazz({ app, permissions, coreOptions: { appId: randomUUID() } });
  cleanups.push(() => backend.stop());
  const accountStore = await installPlatform();
  // An RN app scoped by its endpoint, as one was before it learned its app's
  // id: an encrypting core refuses a device account founded there.
  const session = await createJazzClient({
    scope: endpointScope(backend.url),
    serverUrl: backend.url,
    initial: "device",
    store: accountStore,
    encryption: { app, store: memoryPrivateStore() },
  });
  cleanups.push(() => session.close());
  const started = Date.now();
  const error = await session.db.encryption.ready({ timeoutMs: 60_000 }).then(
    () => undefined,
    (failure: unknown) => failure,
  );
  expect(error).toMatchObject({ code: "auth-failed" });
  expect(String((error as Error).message)).toMatch(/refused this account's credential/);
  // Well before the verification timeout.
  expect(Date.now() - started).toBeLessThan(20_000);
}, 120_000);
