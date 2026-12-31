import { afterEach, expect, it } from "vitest";
import { startJazzClient } from "../../src/client/index.js";
import { createDb as createLocalFirstDb } from "../../src/runtime/default-create-db.js";
import { generateAuthSecret } from "../../src/runtime/auth-secret-store.js";
import { createBrowserStorageOwner } from "../../src/runtime/browser-worker-config.js";
import { SharedBrowserForegroundNodeLease } from "../../src/runtime/native-runtime/browser-shared-worker-connection.js";
import { sessionTabApp as app } from "./session-tab-schema.js";
import { uniqueDbName, waitForCondition } from "./support.js";

// WebKit can end a worker with a page's request for its lease under way, and
// start it again: nothing answers that request. Here the page's messages (or
// the worker's answer) are lost on purpose, so every browser shows it.

const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

type Connection = { port: MessagePort; received: string[] };

/** Let `prepare` tamper with each connection this page opens to a worker. */
function onEachConnection(prepare: (connection: Connection, index: number) => void) {
  const connections: Connection[] = [];
  const { SharedWorker } = globalThis;
  globalThis.SharedWorker = class extends SharedWorker {
    constructor(url: string | URL, options?: string | WorkerOptions) {
      super(url, options);
      const connection: Connection = { port: this.port, received: [] };
      this.port.addEventListener("message", ({ data }) => connection.received.push(data?.type));
      connections.push(connection);
      prepare(connection, connections.length - 1);
    }
  };
  cleanups.push(() => {
    globalThis.SharedWorker = SharedWorker;
  });
  return connections;
}

const loseMessages = ({ port }: Connection, type?: string) => {
  const post = port.postMessage.bind(port) as (message: unknown) => void;
  port.postMessage = (message: { type?: string }) => {
    if (type && message.type !== type) post(message);
  };
};

function newStore() {
  const dbName = uniqueDbName("lost-lease-request");
  const storageOwner = createBrowserStorageOwner({ appId: dbName, secret: generateAuthSecret() });
  return { dbName, storageOwner };
}

/** The leases that the store itself counts as in use, and as given up for good. */
async function storedLeases(dbName: string) {
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const request = indexedDB.open(dbName);
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
  try {
    const pool = await new Promise<{ active: { node: ArrayBuffer }[]; retired: ArrayBuffer[] }>(
      (resolve, reject) => {
        const request = db
          .transaction("storage-manifest", "readonly")
          .objectStore("storage-manifest")
          .get("foreground-node-leases-v1");
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      },
    );
    const bytes = (node: ArrayBuffer) => [...new Uint8Array(node)].join();
    return { active: pool.active.map(({ node }) => bytes(node)), retired: pool.retired.map(bytes) };
  } finally {
    db.close();
  }
}

for (const lost of ["probe-foreground-node-lease-worker", "acquire-foreground-node-lease"]) {
  it(`asks again when its worker never gets "${lost}"`, async () => {
    const connections = onEachConnection((connection, index) => {
      if (index === 0) loseMessages(connection, lost);
    });
    const { dbName, storageOwner } = newStore();
    const started = performance.now();
    const lease = await SharedBrowserForegroundNodeLease.acquire({ dbName, storageOwner });
    cleanups.push(() => lease.retire());
    expect(performance.now() - started).toBeLessThan(6_000);
    expect(connections).toHaveLength(2);
    expect((await storedLeases(dbName)).active).toEqual([lease.node.join()]);
  }, 30_000);
}

it("gives a lease back that arrives after another request got one", async () => {
  // The worker answers the first request, but the page doesn't see it.
  const connections = onEachConnection(({ port }, index) => {
    if (index > 0) return;
    port.addEventListener("message", (event) => {
      if (event.data?.type === "foreground-node-lease-ready") event.stopImmediatePropagation();
    });
  });
  const { dbName, storageOwner } = newStore();
  const lease = await SharedBrowserForegroundNodeLease.acquire({ dbName, storageOwner });
  cleanups.push(() => lease.retire());
  expect(connections).toHaveLength(2);
  expect(connections[0]!.received).toContain("foreground-node-lease-ready");
  await waitForCondition(
    async () => connections[0]!.received.includes("foreground-node-lease-cancelled"),
    5_000,
    "the worker should take the first lease back",
  );
  const { active, retired } = await storedLeases(dbName);
  expect(active).toEqual([lease.node.join()]);
  expect(retired).toHaveLength(1);
}, 30_000);

it("opens the store once for all requests to a slow worker", async () => {
  const connections = onEachConnection(() => {});
  const { dbName, storageOwner } = newStore();
  // The worker can't open the store while this page is setting it up.
  let settingUp = true;
  const blocked = new Promise<void>((resolve) => {
    const request = indexedDB.open(dbName);
    request.onupgradeneeded = () => {
      const store = request.result.createObjectStore("blocker");
      const keepOpen = () => {
        if (settingUp) store.get(0).onsuccess = keepOpen;
        else request.transaction!.abort();
      };
      keepOpen();
    };
    request.onerror = () => resolve();
  });
  const acquiring = SharedBrowserForegroundNodeLease.acquire({ dbName, storageOwner });
  await waitForCondition(
    async () => connections.length === 3,
    8_000,
    "the page should ask 3 times",
  );
  await new Promise((resolve) => setTimeout(resolve, 500));
  settingUp = false;
  await blocked;

  const lease = await acquiring;
  cleanups.push(() => lease.retire());
  const received = () => connections.flatMap((connection) => connection.received);
  await waitForCondition(
    async () =>
      received().filter((type) => type === "foreground-node-lease-cancelled").length === 2,
    5_000,
    "the worker should cancel the two other requests",
  );
  // A second opening would have found the store held, and said so.
  expect(received()).not.toContain("foreground-node-lease-busy");
  expect(received()).not.toContain("foreground-node-lease-error");
  expect((await storedLeases(dbName)).active).toEqual([lease.node.join()]);
}, 30_000);

it('"Try again" starts the session after nothing answered', async () => {
  let losing = true;
  onEachConnection((connection) => {
    if (losing) loseMessages(connection, "acquire-foreground-node-lease");
  });
  const session = startJazzClient({
    serverUrl: null,
    initial: "device",
    localFirst: "now",
    client: async () => ({ createClient: createLocalFirstDb }),
  });
  cleanups.push(() => session.close());
  await waitForCondition(
    async () => session.getSnapshot().status === "error",
    20_000,
    "the start should fail after 10 seconds",
  );
  expect(session.getSnapshot().error?.message).toContain("did not issue a foreground node lease");

  losing = false;
  await session.retry();
  expect(session.getSnapshot().status).toBe("ready");
  await session.db.insert(app.tasks, { title: "after the retry" }).wait({ tier: "local" });
}, 60_000);
