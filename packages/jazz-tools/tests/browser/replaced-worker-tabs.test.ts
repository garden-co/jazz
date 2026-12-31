import { afterEach, expect, it, type TestContext } from "vitest";
import { server } from "vitest/browser";
import {
  INDEXEDDB_BROWSER_WORKER_EPOCH_KEY,
  INDEXEDDB_STORAGE_MANIFEST_STORE,
} from "../../src/runtime/indexeddb-page-store.js";
import { uniqueDbName } from "./support.js";
import { openSessionTab } from "./session-tab.js";
import {
  sessionTabApp as app,
  sessionTabPermissions as permissions,
} from "./session-tab-schema.js";
import { deploy, getJazzServerInfo, jazzAppVisitor, startJazzApp } from "./testing-server.js";

// WebKit replaces a shared worker that still has tabs: with two of them open,
// close the first, open a third, and close the second. The third tab's port
// then belongs to a new, empty worker, and nothing tells the page. The other
// engines keep the worker.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(() => {});
});

/** The worker that has the store, the only one: it writes an ID of its own into it. */
async function storeWorker(): Promise<string> {
  const lockPrefix = "jazz:browser-physical-database:";
  const { held = [] } = await navigator.locks.query();
  const stores = held.filter(({ name }) => name?.startsWith(lockPrefix));
  expect(stores).toHaveLength(1);
  const database = await answer(indexedDB.open(stores[0]!.name!.slice(lockPrefix.length)));
  try {
    const { epoch } = await answer(
      database
        .transaction(INDEXEDDB_STORAGE_MANIFEST_STORE)
        .objectStore(INDEXEDDB_STORAGE_MANIFEST_STORE)
        .get(INDEXEDDB_BROWSER_WORKER_EPOCH_KEY),
    );
    expect(epoch).toEqual(expect.any(String));
    return epoch;
  } finally {
    database.close();
  }
}

const answer = <T>(request: IDBRequest<T>) =>
  new Promise<T>((resolve, reject) => {
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });

/**
 * Whether the test saw what it is for: only WebKit replaces the worker, and
 * not if another page of this browser, such as an earlier test file's, runs it.
 */
function expectReplaced(replaced: boolean, { skip }: TestContext) {
  if (server.browser !== "webkit") expect(replaced).toBe(false);
  else skip(!replaced, "WebKit kept the worker: run this file on its own");
}

/** Opens tabs of an app of its own, each with its data in the one local store. */
async function sessionTabs(name: string) {
  const { appId, serverUrl: coreUrl, adminSecret } = await getJazzServerInfo(uniqueDbName(name));
  await deploy({ appId, serverUrl: coreUrl, adminSecret, app, permissions });
  const backend = await startJazzApp(
    { appId, serverUrl: coreUrl, adminSecret },
    { schema: app, permissions },
  );
  const visitorUrl = await jazzAppVisitor(backend);
  return async (id: string) => {
    const tab = await openSessionTab(`${name}-${id}`, visitorUrl, { localFirst: "now" });
    cleanups.push(() => tab.close());
    return tab;
  };
}

it("a tab whose worker the browser replaced goes on saving", async (context) => {
  const open = await sessionTabs("replaced-worker");
  const first = await open("first");
  await first.insert("from the first tab");
  const second = await open("second");
  await second.insert("from the second tab");
  await first.close();
  const third = await open("third");
  await third.insert("from the third tab");

  // Without word from the new worker, a tab notices only when its health
  // check goes unanswered, up to a minute later. Until then, closing the
  // second tab and saving in the third one would both wait.
  const worker = await storeWorker();
  const start = Date.now();
  await second.close();
  await third.insert("after the second tab closed");
  expect(Date.now() - start).toBeLessThan(15_000);
  const replaced = (await storeWorker()) !== worker;

  // The change is in this browser's store: a tab opened later has it.
  await third.close();
  const fourth = await open("fourth");
  await expect
    .poll(async () => (await fourth.state()).titles.sort(), { timeout: 15_000 })
    .toEqual([
      "after the second tab closed",
      "from the first tab",
      "from the second tab",
      "from the third tab",
    ]);
  expectReplaced(replaced, context);
}, 120_000);

it("tabs that lost their worker together share the new one, and every save arrives once", async (context) => {
  const open = await sessionTabs("replaced-worker-shared");
  const first = await open("first");
  const others = [await open("second"), await open("third"), await open("fourth")];
  const titles: string[] = [];
  const save = (when: string) =>
    others.map((tab, index) => {
      titles.push(`${when} ${index}`);
      return tab.insert(`${when} ${index}`);
    });
  await Promise.all(save("before"));
  const worker = await storeWorker();
  const start = Date.now();
  // Saves on their way while the worker goes, and right after.
  const during = save("during");
  await first.close();
  await Promise.all([...during, ...save("after")]);
  expect(Date.now() - start).toBeLessThan(15_000);

  const replaced = (await storeWorker()) !== worker;
  for (const tab of others)
    await expect
      .poll(async () => (await tab.state()).titles.sort(), { timeout: 15_000 })
      .toEqual([...titles].sort());
  expectReplaced(replaced, context);
}, 120_000);
