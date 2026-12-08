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

const ITERATIONS = 250;
it("probe: the RN client's own space opens for a Node member it adds, repeated", async () => {
  const failures: string[] = [];
  for (let iteration = 0; iteration < ITERATIONS; iteration++) {
    const started = Date.now();
    const { db, account, node } = await open();
    const project = randomUUID();
    const self = await db.encryption.members.row({ table: "projects", id: project }, account);
    const member = await db.encryption.members.row(
      { table: "projects", id: project },
      node.account,
    );
    const created = await db.transaction((tx) => {
      tx.insert(app.projects, { name: "react native's", ownerId: account }, { id: project });
      tx.insert(app.__e2ee_members, self);
      tx.insert(app.__e2ee_members, member);
    });
    await created.wait({ tier: "global" });
    await db.insert(app.tasks, { projectId: project, title: "react native secret" }).wait({
      tier: "global",
    });
    const beforeDeliver = Date.now() - started;
    const outcome = await db.encryption.keys.deliver();
    if (outcome.failed) {
      const second = await db.encryption.keys.deliver();
      failures.push(
        `iteration ${iteration} at ${beforeDeliver}ms: ${JSON.stringify(outcome)} then ${JSON.stringify(second)}`,
      );
    }
    for (const cleanup of cleanups.splice(0).reverse())
      await Promise.resolve(cleanup()).catch(() => undefined);
  }
  console.log(`PROBE ${failures.length} of ${ITERATIONS} failed`);
  expect(failures).toEqual([]);
}, 600_000);
