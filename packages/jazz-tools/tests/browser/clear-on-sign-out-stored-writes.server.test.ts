import { afterEach, describe, expect, it, vi } from "vitest";
import { commands } from "vitest/browser";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { resolveDefaultPersistentDbName } from "../../src/runtime/db.js";
import { isThinDb } from "../../src/runtime/local-first-upgrade.js";
import { openBrowserSessionCore } from "../../src/session/create-jazz-session.js";
import { app as encryptedApp } from "../fixtures/encrypted/jazz.generated.js";
import encryptedPermissions from "../fixtures/encrypted/jazz.permissions.json";
import { vfsPages, vfsPath } from "./idb-vfs.js";
import {
  sessionTabApp as app,
  sessionTabPermissions as permissions,
} from "./session-tab-schema.js";
import { uniqueDbName, waitForCondition } from "./support.js";
import {
  deploy,
  getJazzServerInfo,
  jazzAppFetch,
  jazzAppVisitor,
  jazzServerStoreHolds,
  startJazzApp,
} from "./testing-server.js";

/** Another user of the encrypted app, in Node (tests/browser/encrypted-node-peer-node.ts). */
const creator = commands as unknown as {
  encryptedNodePeerOpen(id: string, frontUrl: string): Promise<string>;
  encryptedNodePeerCreateProject(id: string, name: string): Promise<string>;
  encryptedNodePeerAddMember(id: string, project: string, account: string): Promise<void>;
  encryptedNodePeerInsertTask(id: string, project: string, title: string): Promise<void>;
  encryptedNodePeerTaskTitles(id: string, project: string): Promise<string[]>;
  encryptedNodePeerClose(id: string): Promise<void>;
};

/**
 * Alice wrote a task offline and closed the page. On her next visit she signs
 * out before the page read or wrote anything. With `clearOnSignOut` the task
 * uploads before her data is wiped, or the sign-out says that it is lost.
 */
describe("a sign-out with clearOnSignOut as the page's first act", () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
    vi.restoreAllMocks();
  });

  /** The app's server, and Alice's visits to its page. */
  async function serve(
    schema: typeof app | typeof encryptedApp,
    rules: typeof permissions | typeof encryptedPermissions,
  ) {
    const name = uniqueDbName("stored-writes");
    const server = await getJazzServerInfo(name, { onDisk: true });
    const at = {
      appId: server.appId,
      serverUrl: server.serverUrl,
      adminSecret: server.adminSecret,
    };
    await deploy({ ...at, app: schema, permissions: rules });
    const backend = await startJazzApp(at, { schema, permissions: rules });
    const url = await jazzAppVisitor(backend);
    const pageFetch = globalThis.fetch;
    globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) =>
      (input instanceof Request ? input.url : String(input)).startsWith(new URL(url).origin)
        ? jazzAppFetch(input, init)
        : pageFetch(input, init)) as typeof fetch;
    cleanups.push(() => (globalThis.fetch = pageFetch));
    const visit = async ({ encryption = schema === encryptedApp } = {}) => {
      const localFirst = await import("../../src/local-first/index.js");
      const session = await openBrowserSessionCore({
        scope: at.appId,
        serverUrl: url,
        fetch: jazzAppFetch,
        initial: "device",
        clearOnSignOut: true,
        client: async () => ({ ...localFirst, createClient: createLocalFirstDb }),
        ...(encryption ? { encryption: { app: encryptedApp } } : {}),
      } as never);
      cleanups.push(() => session.close());
      await waitForCondition(
        async () => {
          const { client } = session.getSnapshot();
          return !!client && !isThinDb(client.db);
        },
        30_000,
        "the local-first client",
      );
      return { session, db: session.getSnapshot().client!.db };
    };
    const watchWarnings = () => {
      const warned = vi.spyOn(console, "warn").mockImplementation(() => {});
      return () =>
        warned.mock.calls.map(([text]) => String(text)).filter((text) => /wiped/.test(text));
    };
    return {
      front: backend.serverUrl,
      visit,
      watchWarnings,
      holds: async (text: string) => (await jazzServerStoreHolds(backend, [text]))[0],
    };
  }

  /** Alice's next visit, her store holding "offline-row", which the server lacks. */
  async function revisit() {
    const server = await serve(app, permissions);
    const { visit } = server;
    const first = await visit();
    const path = await vfsPath(resolveDefaultPersistentDbName(first.db.getConfig()));
    await first.db.insert(app.tasks, { title: "synced-row" }).wait({ tier: "global" });
    await first.db.disconnect();
    await first.db.insert(app.tasks, { title: "offline-row" }).wait({ tier: "local" });
    const holds = async () => (await vfsPages(path, "offline-row")).holding > 0;
    await waitForCondition(holds, 15_000, "the task in IndexedDB");
    await first.session.close();
    const warnings = server.watchWarnings();
    return {
      ...(await visit()),
      holds,
      uploaded: () => server.holds("offline-row"),
      warnings,
    };
  }

  it("uploads what the store holds, then wipes it", async () => {
    const alice = await revisit();
    await alice.session.logout();
    expect(alice.session.getSnapshot().status).toBe("signed-out");
    expect(await alice.uploaded()).toBe(true);
    expect(await alice.holds()).toBe(false);
    expect(alice.warnings()).toEqual([]);
  }, 90_000);

  it("wipes it at once when disconnected, and says what is lost", async () => {
    const alice = await revisit();
    await alice.db.disconnect();
    const started = Date.now();
    await alice.session.logout();
    expect(Date.now() - started).toBeLessThan(4_000);
    expect(alice.session.getSnapshot().status).toBe("signed-out");
    expect(await alice.uploaded()).toBe(false);
    expect(await alice.holds()).toBe(false);
    expect(alice.warnings()).toEqual([expect.stringContaining("wiped 1 write(s)")]);
  }, 90_000);

  it("uploads an encrypted write whose key is settled", async () => {
    const server = await serve(encryptedApp, encryptedPermissions);
    const alice = await server.visit();
    expect(await alice.db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
    const account = alice.session.getSnapshot().account!.id;
    const projectId = crypto.randomUUID();
    const self = await alice.db.encryption.members.row(
      { table: "projects", id: projectId },
      account,
    );
    const project = await alice.db.transaction((tx) => {
      tx.insert(encryptedApp.projects, { name: "plans", ownerId: account }, { id: projectId });
      tx.insert(encryptedApp.__e2ee_members, self);
    });
    await project.wait({ tier: "global" });
    const task = (label: string) =>
      alice.db.insert(encryptedApp.tasks, { projectId, title: "secret", label });
    await task("synced-row").wait({ tier: "global" });
    await alice.db.disconnect();
    await task("offline-row").wait({ tier: "local" });
    await alice.session.close();

    const warnings = server.watchWarnings();
    const next = await server.visit();
    await next.session.logout();
    expect(await server.holds("offline-row")).toBe(true);
    expect(warnings()).toEqual([]);
  }, 90_000);

  /** Contract: one just written, whose key isn't made yet, uploads too. */
  it("uploads an encrypted write made right before the sign-out", async () => {
    const server = await serve(encryptedApp, encryptedPermissions);
    const alice = await server.visit();
    expect(await alice.db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
    const account = alice.session.getSnapshot().account!.id;
    const projectId = crypto.randomUUID();
    const self = await alice.db.encryption.members.row(
      { table: "projects", id: projectId },
      account,
    );
    const project = await alice.db.transaction((tx) => {
      tx.insert(encryptedApp.projects, { name: "plans", ownerId: account }, { id: projectId });
      tx.insert(encryptedApp.__e2ee_members, self);
    });
    await project.wait({ tier: "global" });
    const warnings = server.watchWarnings();
    alice.db.insert(encryptedApp.tasks, { projectId, title: "secret", label: "last-row" });
    expect(alice.db.getSyncStatus().pendingUploads).toBe(1);
    await alice.session.logout();
    expect(await server.holds("last-row")).toBe(true);
    expect(warnings()).toEqual([]);
  }, 90_000);

  it.each([
    { page: "the app", encryption: true },
    { page: "a page without the app's encryption", encryption: false },
  ])(
    "keeps back an encrypted write whose key isn't settled in $page, and says that it is lost",
    async ({ encryption }) => {
      const server = await serve(encryptedApp, encryptedPermissions);
      const alice = await server.visit();
      expect(await alice.db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
      const account = alice.session.getSnapshot().account!.id;
      // Only the project's creator may make its key, and has made none yet.
      await creator.encryptedNodePeerOpen("creator", server.front);
      cleanups.push(() => creator.encryptedNodePeerClose("creator"));
      const projectId = await creator.encryptedNodePeerCreateProject("creator", "plans");
      await creator.encryptedNodePeerAddMember("creator", projectId, account);
      const project = encryptedApp.projects.where({ id: projectId });
      await waitForCondition(
        async () => (await alice.db.all(project, { tier: "remote" })).length > 0,
        30_000,
        "the project reaches Alice",
      );
      await alice.db
        .insert(encryptedApp.tasks, { projectId, title: "waits", label: "held-row" })
        .wait({ tier: "local" });
      await waitForCondition(
        async () => {
          const [write] = await alice.db.encryption.waitingWrites.list();
          return write?.waitsFor.type === "space-key";
        },
        30_000,
        "the task waits for the key",
      );
      await alice.session.close();

      const warnings = server.watchWarnings();
      const next = await server.visit({ encryption });
      await next.session.logout();
      // Its label isn't encrypted, so it would show there.
      expect(await server.holds("held-row")).toBe(false);
      expect(warnings()).toEqual([expect.stringContaining("wiped 1 write(s)")]);
      await creator.encryptedNodePeerInsertTask("creator", projectId, "from the creator");
      expect(await creator.encryptedNodePeerTaskTitles("creator", projectId)).toEqual([
        "from the creator",
      ]);
    },
    120_000,
  );
});
