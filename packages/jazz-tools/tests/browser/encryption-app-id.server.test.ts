import { afterEach, expect, it } from "vitest";
import { commands } from "vitest/browser";
import { createJazzClient } from "../../src/session/create-jazz-session.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { isThinDb } from "../../src/runtime/local-first-upgrade.js";
import { localFirstAccountId } from "../../src/accounts/local-first.js";
import { encryptionStoreScope } from "../../src/encryption/store-scope.js";
import { browserPrivateStore } from "../../src/encryption/browser-store.js";
import { uniqueDbName, waitForCondition } from "./support.js";
import {
  deploy,
  getJazzServerInfo,
  jazzAppFetch,
  jazzAppVisitor,
  startJazzApp,
} from "./testing-server.js";
import { app } from "../fixtures/encrypted/jazz.generated.js";
import permissions from "../fixtures/encrypted/jazz.permissions.json";

// A browser names no app: it syncs with its endpoint. Before it learned its
// app's id from its backend, it used the endpoint URL as its device account's
// namespace and its end-to-end encryption domain, so an encrypting core
// refused its device account and it shared no keys with the app's Node and
// native clients, which use the app's id. These tests open the browser with
// no `scope` (the old workaround) and share one space with a Node client.

type PeerCommands = {
  encryptedNodePeerOpen(
    id: string,
    frontUrl: string,
    options?: { withoutAppId?: boolean },
  ): Promise<string>;
  encryptedNodePeerCreateProject(id: string, name: string): Promise<string>;
  encryptedNodePeerAddMember(id: string, project: string, account: string): Promise<void>;
  encryptedNodePeerInsertTask(id: string, project: string, title: string): Promise<void>;
  encryptedNodePeerTaskTitles(id: string, project: string): Promise<string[]>;
  encryptedNodePeerClose(id: string): Promise<void>;
};
const peer = commands as unknown as PeerCommands;

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(() => {});
  localStorage.clear();
});

async function serverAt(name: string) {
  const core = await getJazzServerInfo(uniqueDbName(name));
  const { appId, serverUrl: coreUrl, adminSecret } = core;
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
  return { url, appId, front: backend.serverUrl };
}

/** A page load with no `scope`: a device account and the app's encryption. */
async function load(server: { url: string }, dbName: string) {
  const session = await createJazzClient({
    serverUrl: server.url,
    driver: { type: "persistent", dbName },
    fetch: jazzAppFetch,
    initial: "device",
    client: async () => ({ createClient: createLocalFirstDb }),
    encryption: { app },
  } as never);
  cleanups.push(() => session.close());
  await waitForCondition(
    async () => {
      const client = session.getSnapshot().client;
      return !!client && !isThinDb(client.db);
    },
    30_000,
    "The session should upgrade to local-first",
  );
  return session;
}

async function titles(db: any, project: string): Promise<string[]> {
  const rows = await db.all(app.tasks.where({ projectId: project }), { tier: "remote" });
  return rows.map((row: { title: string }) => row.title).sort();
}

it("a browser with no scope founds its device account under the app id and shares an encrypted space with a Node client, both ways", async () => {
  const server = await serverAt("encryption-app-id");
  const session = await load(server, uniqueDbName("encryption-app-id-db"));
  const db = session.getSnapshot().client!.db;
  // The device account an encrypting core admits: founded under the app id
  // its backend named, not the endpoint.
  expect(await db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
  const user = session.getSnapshot().user!;
  expect(user.accountId).toBe(localFirstAccountId(server.appId, user.identity!.subject));
  // Its keys are kept under the app id, the domain Node and native clients use.
  expect(
    await browserPrivateStore().list(encryptionStoreScope(server.appId, "dev", user.accountId)),
  ).toContain("device");

  cleanups.push(() => peer.encryptedNodePeerClose("node"));
  const nodeAccount = await peer.encryptedNodePeerOpen("node", server.front);

  // Node makes the space and adds the browser; the browser reads Node's row.
  const project = await peer.encryptedNodePeerCreateProject("node", "shared");
  await peer.encryptedNodePeerAddMember("node", project, user.accountId);
  await peer.encryptedNodePeerInsertTask("node", project, "from node");
  await waitForCondition(
    async () => (await titles(db, project)).includes("from node"),
    40_000,
    "The browser should read the Node client's encrypted task",
  );

  // The browser writes in the same space; Node reads it.
  await db.insert(app.tasks, { projectId: project, title: "from the browser" }).wait({
    tier: "global",
  });
  await db.encryption.keys.deliver();
  await waitForCondition(
    async () =>
      (await peer.encryptedNodePeerTaskTitles("node", project)).includes("from the browser"),
    40_000,
    "The Node client should read the browser's encrypted task",
  );
  expect(await peer.encryptedNodePeerTaskTitles("node", project)).toEqual([
    "from node",
    "from the browser",
  ]);
  expect(nodeAccount).not.toBe(user.accountId);
}, 180_000);

it("the browser's own space opens for a Node member it adds", async () => {
  const server = await serverAt("encryption-app-id-browser-space");
  const session = await load(server, uniqueDbName("encryption-app-id-browser-space-db"));
  const db = session.getSnapshot().client!.db;
  expect(await db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
  const account = session.getSnapshot().user!.accountId;
  cleanups.push(() => peer.encryptedNodePeerClose("node-2"));
  const nodeAccount = await peer.encryptedNodePeerOpen("node-2", server.front);

  const project = crypto.randomUUID();
  const self = await db.encryption.members.row({ table: "projects", id: project }, account);
  const member = await db.encryption.members.row({ table: "projects", id: project }, nodeAccount);
  const written = await db.transaction((tx: any) => {
    tx.insert(app.projects, { name: "browser's", ownerId: account }, { id: project });
    tx.insert(app.__e2ee_members, self);
    tx.insert(app.__e2ee_members, member);
  });
  await written.wait({ tier: "global" });
  await db.insert(app.tasks, { projectId: project, title: "browser secret" }).wait({
    tier: "global",
  });
  await db.encryption.keys.deliver();
  await waitForCondition(
    async () =>
      (await peer.encryptedNodePeerTaskTitles("node-2", project)).includes("browser secret"),
    40_000,
    "The Node member should read the browser's space",
  );
}, 180_000);

it("ready() fails at once with the server's reason when an encrypting core refuses the device account", async () => {
  const server = await serverAt("encryption-app-id-refused");
  // A browser scoped by its endpoint, as one was before it learned its app's
  // id: an encrypting core refuses a device account founded there.
  const session = await createJazzClient({
    scope: new URL(server.url).origin + new URL(server.url).pathname.replace(/\/$/, ""),
    serverUrl: server.url,
    driver: { type: "persistent", dbName: uniqueDbName("encryption-app-id-refused-db") },
    fetch: jazzAppFetch,
    initial: "device",
    client: async () => ({ createClient: createLocalFirstDb }),
    encryption: { app },
  } as never);
  cleanups.push(() => session.close());
  await waitForCondition(
    async () => {
      const client = session.getSnapshot().client;
      return !!client && !isThinDb(client.db);
    },
    30_000,
    "The session should upgrade to local-first",
  );
  const db = session.getSnapshot().client!.db;
  const started = Date.now();
  const error = await db.encryption.ready({ timeoutMs: 60_000 }).then(
    () => undefined,
    (failure: unknown) => failure,
  );
  expect(error).toMatchObject({ code: "auth-failed" });
  expect(String((error as Error).message)).toMatch(/refused this account's credential/);
  // Well before the verification timeout.
  expect(Date.now() - started).toBeLessThan(20_000);
}, 120_000);

it("shares an encrypted space both ways with a Node client that names no appId (the docs' Node example)", async () => {
  const server = await serverAt("encryption-app-id-node-unnamed");
  const session = await load(server, uniqueDbName("encryption-app-id-node-unnamed-db"));
  const db = session.getSnapshot().client!.db;
  expect(await db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
  const account = session.getSnapshot().user!.accountId;
  cleanups.push(() => peer.encryptedNodePeerClose("node-unnamed"));
  await peer.encryptedNodePeerOpen("node-unnamed", server.front, { withoutAppId: true });

  const project = await peer.encryptedNodePeerCreateProject("node-unnamed", "shared");
  await peer.encryptedNodePeerAddMember("node-unnamed", project, account);
  await peer.encryptedNodePeerInsertTask("node-unnamed", project, "from node");
  await waitForCondition(
    async () => (await titles(db, project)).includes("from node"),
    40_000,
    "The browser should read the Node client's encrypted task",
  );
  await db.insert(app.tasks, { projectId: project, title: "from the browser" }).wait({
    tier: "global",
  });
  await db.encryption.keys.deliver();
  await waitForCondition(
    async () =>
      (await peer.encryptedNodePeerTaskTitles("node-unnamed", project)).includes(
        "from the browser",
      ),
    40_000,
    "The Node client should read the browser's encrypted task",
  );
}, 180_000);
