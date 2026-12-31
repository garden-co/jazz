import { afterEach, expect, it } from "vitest";
import { commands } from "vitest/browser";
import { createJazzClient } from "../../src/session/create-jazz-session.js";
import { startJazzClient } from "../../src/client/index.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { isStoreHeldByAnotherTabError } from "../../src/runtime/store-held-by-another-tab-error.js";
import { isThinDb } from "../../src/runtime/local-first-upgrade.js";
import { uniqueDbName, waitForCondition } from "./support.js";
import { openSessionTab } from "./session-tab.js";
import { app as encryptedApp } from "../fixtures/encrypted/jazz.generated.js";
import encryptedPermissions from "../fixtures/encrypted/jazz.permissions.json";
import { sessionTabApp as app, sessionTabPermissions } from "./session-tab-schema.js";
import {
  deploy,
  getJazzServerInfo,
  jazzAppFetch,
  jazzAppVisitor,
  startJazzApp,
} from "./testing-server.js";

// A deploy that changed the address of the worker file while a tab is open:
// this page's worker is another one than the open tab's, and only one of them
// can have the account's store. This tab joins once the other has closed.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(() => {});
});

const plain = { app: app as object, permissions: sessionTabPermissions as object };

/** The app's backend, and the worker address of a later deployment of the app. */
async function deployedAgain(name: string, app = plain.app, permissions = plain.permissions) {
  const { appId, serverUrl: coreUrl, adminSecret } = await getJazzServerInfo(uniqueDbName(name));
  await deploy({
    appId,
    serverUrl: coreUrl,
    adminSecret,
    app: app as never,
    permissions: permissions as never,
  });
  const backend = await startJazzApp(
    { appId, serverUrl: coreUrl, adminSecret },
    { schema: app as never, permissions: permissions as never },
  );
  const visitorUrl = await jazzAppVisitor(backend);
  // The backend answers no CORS: send the session's own requests to it from Node.
  const pageFetch = globalThis.fetch;
  globalThis.fetch = ((input: RequestInfo | URL, init?: RequestInit) => {
    const url = input instanceof Request ? input.url : String(input);
    return url.startsWith(new URL(visitorUrl).origin)
      ? jazzAppFetch(input, init)
      : pageFetch(input, init);
  }) as typeof fetch;
  cleanups.push(async () => {
    globalThis.fetch = pageFetch;
  });

  return {
    serverUrl: visitorUrl,
    config: {
      serverUrl: visitorUrl,
      fetch: jazzAppFetch,
      initial: "device" as const,
      client: async () => ({ createClient: createLocalFirstDb }),
      // Part of the worker's address.
      runtimeSources: { wasmVersion: "next-deployment" },
    },
  };
}

/** How many workers hold the store of `serverUrl`'s account now. */
async function storeHolders(serverUrl: string): Promise<number> {
  const { held = [] } = await navigator.locks.query();
  return held.filter((lock) => lock.name?.startsWith(`jazz:browser-physical-database:${serverUrl}`))
    .length;
}

const titles = (rows: { title: string }[]) => rows.map((row) => row.title).sort();

for (const end of ["close", "crash"] as const) {
  it(`runs thin beside a tab of an earlier deployment and joins its store after its ${end}`, async () => {
    const { serverUrl, config } = await deployedAgain(`earlier-deployment-${end}`);
    const other = await openSessionTab(`earlier-deployment-${end}`, serverUrl, {
      localFirst: "now",
    });
    cleanups.push(() => other.close());
    await other.insert("synced by the other tab");

    const session = await createJazzClient(config);
    cleanups.push(() => session.close());
    const kept = session.db;
    expect(isThinDb(kept)).toBe(true);
    const seen: string[][] = [];
    kept.subscribe(app.tasks, { onUpdate: (rows) => seen.push(titles(rows)) });
    await waitForCondition(
      async () => seen.at(-1)?.length === 1,
      15_000,
      "this tab should show the synced task",
    );
    await waitForCondition(
      async () => isStoreHeldByAnotherTabError(session.getSnapshot().localFirstUnavailable?.error),
      15_000,
      "this tab should say that another tab holds the store",
    );
    await kept.insert(app.tasks, { title: "from this tab, thin" }).wait({ tier: "global" });
    expect(await storeHolders(serverUrl)).toBe(1);

    await other[end]();
    await waitForCondition(
      async () => session.getSnapshot().localFirst === true,
      20_000,
      "this tab should move to the local store",
    );
    expect(session.db).toBe(kept);
    expect(isThinDb(kept)).toBe(false);
    expect(await storeHolders(serverUrl)).toBe(1);
    await kept.insert(app.tasks, { title: "later" }).wait({ tier: "global" });
    const all = ["from this tab, thin", "later", "synced by the other tab"];
    expect(titles(await kept.all(app.tasks))).toEqual(all);
    await waitForCondition(
      async () => JSON.stringify(seen.at(-1)) === JSON.stringify(all),
      15_000,
      "the list should show every task",
    );
    // No list came without a task that an earlier one had.
    for (const [index, rows] of seen.entries())
      expect(rows).toEqual(expect.arrayContaining(seen[index - 1] ?? []));
  }, 90_000);
}

it("waits while another tab uses the store, also when no worker holds it", async () => {
  const { serverUrl, config } = await deployedAgain("earlier-deployment-worker-replaced");
  const other = await openSessionTab("earlier-deployment-worker-replaced", serverUrl, {
    localFirst: "now",
  });
  cleanups.push(() => other.close());
  await other.insert("synced by the other tab");
  const session = await createJazzClient(config);
  cleanups.push(() => session.close());
  expect(isThinDb(session.db)).toBe(true);
  await waitForCondition(
    async () => isStoreHeldByAnotherTabError(session.getSnapshot().localFirstUnavailable?.error),
    15_000,
    "this tab should find the store held",
  );

  // WebKit can replace a worker when one of its tabs closes, and nothing holds
  // the store until the new one has started. Here another tab stays open (its
  // lock does) and has no worker at all.
  const { held = [] } = await navigator.locks.query();
  const tabLocks = held.filter((lock) => lock.name?.startsWith("jazz-replica-v1:"));
  expect(tabLocks).toHaveLength(1);
  let closeLastTab!: () => void;
  const lastTab = new Promise<void>((resolve) => (closeLastTab = resolve));
  cleanups.push(async () => closeLastTab());
  await new Promise<void>((resolve) => {
    void navigator.locks.request(tabLocks[0]!.name!, { mode: "shared" }, () => {
      resolve();
      return lastTab;
    });
  });
  await other.close();
  await waitForCondition(
    async () => (await storeHolders(serverUrl)) === 0,
    15_000,
    "the other tab's worker should let go of the store",
  );
  // This tab looks about once a second.
  await new Promise((resolve) => setTimeout(resolve, 4_000));
  expect(await storeHolders(serverUrl)).toBe(0);
  expect(session.getSnapshot().localFirst).toBe(false);

  closeLastTab();
  await waitForCondition(
    async () => session.getSnapshot().localFirst === true,
    20_000,
    "this tab should move to the local store",
  );
}, 90_000);

it('with localFirst: "now" says why it can\'t start, and starts once the other tab closes', async () => {
  const { serverUrl, config } = await deployedAgain("earlier-deployment-now");
  const other = await openSessionTab("earlier-deployment-now", serverUrl, { localFirst: "now" });
  cleanups.push(() => other.close());

  const session = startJazzClient({ ...config, localFirst: "now" });
  cleanups.push(() => session.close());
  await waitForCondition(
    async () => session.getSnapshot().status === "error",
    20_000,
    "this tab should stop waiting after a few seconds",
  );
  expect(isStoreHeldByAnotherTabError(session.getSnapshot().error)).toBe(true);

  await other.close();
  await waitForCondition(
    async () => session.getSnapshot().status === "ready",
    20_000,
    "this tab should start by itself",
  );
  expect(session.getSnapshot().localFirst).toBe(true);
  expect(await storeHolders(serverUrl)).toBe(1);
}, 90_000);

/**
 * Tabs ask for the store once a second. Started this far apart, one finds
 * that the other's worker (its own too) already took it.
 */
const halfARound = () => new Promise((resolve) => setTimeout(resolve, 500));

// Both have the same worker: once it holds the store, the second joins it.
for (const localFirst of ["background", "now"] as const) {
  it(`two new tabs of one deployment both join the store (localFirst: "${localFirst}")`, async () => {
    const { serverUrl, config } = await deployedAgain(`earlier-deployment-two-${localFirst}`);
    const other = await openSessionTab(`earlier-deployment-two-${localFirst}`, serverUrl, {
      localFirst: "now",
    });
    cleanups.push(() => other.close());
    await other.insert("synced by the other tab");

    const tabs = [startJazzClient({ ...config, localFirst })];
    await halfARound();
    tabs.push(startJazzClient({ ...config, localFirst }));
    for (const tab of tabs) cleanups.push(() => tab.close());
    const held = localFirst === "now" ? "error" : "ready";
    await waitForCondition(
      async () =>
        tabs.every((tab) => {
          const { status, error, localFirstUnavailable } = tab.getSnapshot();
          return (
            status === held && isStoreHeldByAnotherTabError(error ?? localFirstUnavailable?.error)
          );
        }),
      30_000,
      "both tabs should say that another tab holds the store",
    );

    await other.close();
    await waitForCondition(
      async () => tabs.every((tab) => tab.getSnapshot().localFirst),
      20_000,
      "both tabs should have the local store",
    );
    expect(await storeHolders(serverUrl)).toBe(1);
    await tabs[0]!.db.insert(app.tasks, { title: "from the first" }).wait({ tier: "local" });
    await waitForCondition(
      async () => titles(await tabs[1]!.db.all(app.tasks)).includes("from the first"),
      15_000,
      "the second tab should read the first one's write",
    );
  }, 90_000);
}

it("two new tabs of one deployment both read an encrypted column once the other tab closes", async () => {
  const { config } = await deployedAgain(
    "earlier-deployment-encrypted",
    encryptedApp,
    encryptedPermissions,
  );
  const encrypted = { ...config, encryption: { app: encryptedApp } } as never as typeof config;
  // The earlier deployment's tab, with its own worker.
  const { runtimeSources: _next, ...earlier } = encrypted;
  const other = await createJazzClient({ ...earlier, localFirst: "now" });
  cleanups.push(() => other.close());
  expect(await other.db.encryption.ready({ timeoutMs: 40_000 })).toBe("active");
  const projectId = crypto.randomUUID();
  const account = other.getSnapshot().user!.accountId;
  const creator = await other.db.encryption.members.row(
    { table: "projects", id: projectId },
    account,
  );
  const created = await other.db.transaction((tx: any) => {
    tx.insert(encryptedApp.projects, { name: "shared", ownerId: account }, { id: projectId });
    tx.insert(encryptedApp.__e2ee_members, creator);
  });
  await created.wait({ tier: "global" });
  await other.db
    .insert(encryptedApp.tasks, { projectId, title: "secret" } as never)
    .wait({ tier: "global" });

  const tabs = [await createJazzClient(encrypted)];
  await halfARound();
  tabs.push(await createJazzClient(encrypted));
  for (const tab of tabs) cleanups.push(() => tab.close());
  expect(tabs.every((tab) => isThinDb(tab.db))).toBe(true);
  const reads = tabs.map((tab) =>
    tab.db.all(encryptedApp.tasks.where({ projectId } as never) as never),
  );
  await new Promise((resolve) => setTimeout(resolve, 2_500));
  await other.close();
  for (const read of reads) expect(titles((await read) as { title: string }[])).toEqual(["secret"]);
  expect(tabs.every((tab) => tab.getSnapshot().localFirst)).toBe(true);
}, 120_000);

/** Counts how often a worker refused this page a connection. */
function countRefusals(): () => number {
  let refusals = 0;
  const { SharedWorker } = globalThis;
  globalThis.SharedWorker = class extends SharedWorker {
    constructor(url: string | URL, options?: string | WorkerOptions) {
      super(url, options);
      this.port.addEventListener("message", ({ data }) => {
        if (data?.type === "runtime-error") refusals += 1;
      });
    }
  };
  cleanups.push(async () => {
    globalThis.SharedWorker = SharedWorker;
  });
  return () => refusals;
}

it("waits for a worker of the same name at another address, as bundled deployments have", async () => {
  const { serverUrl, config } = await deployedAgain("earlier-deployment-same-name");
  const other = await openSessionTab("earlier-deployment-same-name", serverUrl, {
    localFirst: "now",
  });
  cleanups.push(() => other.close());
  await other.insert("synced by the other tab");

  let asked = 0;
  const { SharedWorker } = globalThis;
  globalThis.SharedWorker = class extends SharedWorker {
    constructor(url: string | URL, options?: string | WorkerOptions) {
      const address = new URL(url, location.href);
      address.searchParams.set("deployment", "next");
      super(address, options);
      asked += 1;
    }
  };
  cleanups.push(async () => {
    globalThis.SharedWorker = SharedWorker;
  });
  const session = await createJazzClient({ ...config, runtimeSources: undefined });
  cleanups.push(() => session.close());
  await waitForCondition(
    async () => isStoreHeldByAnotherTabError(session.getSnapshot().localFirstUnavailable?.error),
    15_000,
    "this tab should find the store held",
  );
  // Another try would take the store while the other tab's worker is replaced.
  const before = asked;
  await new Promise((resolve) => setTimeout(resolve, 5_000));
  expect(asked).toBe(before);
  await other.close();
  await waitForCondition(
    async () => session.getSnapshot().localFirst === true,
    20_000,
    "this tab should move to the local store",
  );
}, 90_000);

for (const count of [1, 2]) {
  it(`${count} waiting tab(s) answer and keep every write when the other tab goes away just after they asked for the store`, async () => {
    const { serverUrl, config } = await deployedAgain(
      `earlier-deployment-just-asked-${count}`,
      encryptedApp,
      encryptedPermissions,
    );
    const encrypted = { ...config, encryption: { app: encryptedApp } } as never as typeof config;
    const projectId = crypto.randomUUID();
    const id = serverUrl;
    await commands.encryptedSessionTab({ action: "open", id, serverUrl, guest: true });
    cleanups.push(() => commands.encryptedSessionTab({ action: "crash", id }));
    await commands.encryptedSessionTab({ action: "createProject", id, projectId });
    await commands.encryptedSessionTab({ action: "tasks", id, projectId, insertTitle: "other" });

    const refusals = countRefusals();
    const tabs: Awaited<ReturnType<typeof createJazzClient>>[] = [];
    while (tabs.length < count) {
      if (tabs.length > 0) await halfARound();
      const tab = await createJazzClient(encrypted);
      cleanups.push(() => tab.close());
      expect(isThinDb(tab.db)).toBe(true);
      tabs.push(tab);
    }
    const task = (title: string) => ({ projectId, title }) as never;
    const waited = tabs.flatMap((tab, index) => {
      tab.db.insert(encryptedApp.tasks, task(`${index} not waited for`));
      tab.db.insert(encryptedApp.notes, { text: `${index} note, not waited for` } as never);
      return [
        tab.db.insert(encryptedApp.tasks, task(`${index} waited for`)).wait({ tier: "global" }),
        tab.db
          .insert(encryptedApp.notes, { text: `${index} note` } as never)
          .wait({ tier: "global" }),
      ];
    });

    // Each tab's worker tells it at once that the store is held; its page goes
    // on asking for about a second. The other tab goes away in between.
    await waitForCondition(
      async () => refusals() >= count,
      15_000,
      "every waiting tab should be refused",
    );
    await new Promise((resolve) => setTimeout(resolve, 250));
    await commands.encryptedSessionTab({ action: "crash", id });

    await Promise.all(waited);
    const all = tabs.flatMap((_, index) => [`${index} not waited for`, `${index} waited for`]);
    const notes = tabs.flatMap((_, index) => [`${index} note`, `${index} note, not waited for`]);
    for (const tab of tabs) {
      const tasks = encryptedApp.tasks.where({ projectId } as never) as never;
      await waitForCondition(
        async () => {
          const rows = (await tab.db.all(tasks)) as { title: string }[];
          const plainRows = (await tab.db.all(encryptedApp.notes as never)) as { text: string }[];
          return (
            JSON.stringify(titles(rows)) === JSON.stringify([...all, "other"].sort()) &&
            JSON.stringify(plainRows.map((row) => row.text).sort()) === JSON.stringify(notes.sort())
          );
        },
        20_000,
        "every tab should read every row",
      );
      expect(tab.getSnapshot().localFirst).toBe(true);
    }
    expect(await storeHolders(serverUrl)).toBe(1);
  }, 120_000);
}
