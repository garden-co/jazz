// The app's backend object closes its Jazz, and with it its socket to the
// core, once nothing uses it, so Cloudflare can evict it: an outgoing
// socket keeps a Durable Object resident. It must never close under a
// browser, an app subscription or an open transaction, and the next request
// gets a new Jazz.
import { join } from "node:path";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createJazzClient } from "../../src/backend/index.js";
import { testPermissions } from "../../src/testing/index.js";
import { app } from "./backend-app.generated.js";
import { bundleWorker } from "./bundle.js";
import { hostBuilt } from "./host.js";
import { startDurableObjectCore, type DurableObjectCore } from "./harness.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

/** The worker's `idleCloseSeconds`, in ms. */
const IDLE_CLOSE_MS = 500;
/** Longer than local workerd waits before it evicts an idle object (70 s, as Cloudflare's least). */
const EVICTION_WAIT_MS = 75_000;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe.skipIf(!hostBuilt && !process.env.CI)("a backend object with no one connected", () => {
  let script: string;
  beforeAll(async () => {
    script = await bundleWorker(join(__dirname, "idle-backend-worker.ts"));
  });

  async function worker(): Promise<DurableObjectCore> {
    const started = await startDurableObjectCore({ script, backend: true });
    cleanups.push(() => started.dispose());
    return started;
  }

  const coreSockets = async (url: string) =>
    (await (await fetch(`${url}/test/core-sockets`)).json()) as number;
  const backend = async (url: string) =>
    (await (await fetch(`${url}/test/backend`)).json()) as {
      generation: string;
      opened: number;
      timeline: string[];
    };
  async function ok(url: string, path: string, body?: string) {
    const response = await fetch(`${url}${path}`, {
      method: body === undefined ? "GET" : "POST",
      body,
    });
    expect(response.status, await response.clone().text()).toBe(200);
    return response;
  }
  /** The core holds no socket: the backend's own link to it is closed. */
  const linkClosed = (url: string) =>
    vi.waitFor(async () => expect(await coreSockets(url)).toBe(0), {
      timeout: 10_000,
      interval: 100,
    });

  it("closes its link to the core once idle, and serves the next request on a new Jazz", async () => {
    const { url } = await worker();
    await ok(url, "/todos", "before");
    expect(await coreSockets(url)).toBeGreaterThan(0);
    expect((await backend(url)).opened).toBe(1);

    await linkClosed(url);

    expect(await (await ok(url, "/todos")).json()).toEqual(["before"]);
    expect((await backend(url)).opened).toBe(2);
    await ok(url, "/todos", "after");
    expect(await (await ok(url, "/todos")).json()).toEqual(["after", "before"]);
    await linkClosed(url);
  });

  it(
    "is evicted once its link to the core is closed, and not while it is open",
    async () => {
      const { url } = await worker();
      await ok(url, "/todos", "one");
      // Control: an app subscription keeps the Jazz, and so its link to the
      // core, open. With that outgoing socket, workerd keeps the object.
      await ok(url, "/test/subscribe", "");
      const { generation } = await backend(url);
      // No request reaches the object while we wait: any, even a probe,
      // would keep it resident.
      await sleep(EVICTION_WAIT_MS);
      expect(await backend(url)).toMatchObject({ generation, opened: 1 });
      expect(await coreSockets(url)).toBeGreaterThan(0);

      // Without the subscription the Jazz closes, and then the object goes.
      await ok(url, "/test/unsubscribe", "");
      await linkClosed(url);
      await sleep(EVICTION_WAIT_MS);
      expect((await backend(url)).generation).not.toBe(generation);
      expect(await (await ok(url, "/todos")).json()).toEqual(["one"]);
    },
    EVICTION_WAIT_MS * 2 + 60_000,
  );

  it("stays open while a browser is connected, and closes once it leaves", async () => {
    const { url } = await worker();
    const session = await createJazzClient({
      app,
      permissions: testPermissions(app, {
        format: 1,
        tables: { todos: { read: "true", insert: "true" } },
      } as never),
      serverUrl: `${url}/jazz`,
      driver: { type: "memory" },
      initial: "device",
    } as never);
    let closed = false;
    cleanups.push(async () => {
      if (!closed) await session.close();
    });
    const guest = session.getSnapshot().client!;
    await guest.db
      .insert(app.todos, { title: "from a browser", done: false })
      .wait({ tier: "global" });

    await sleep(IDLE_CLOSE_MS * 6);
    expect(await coreSockets(url)).toBeGreaterThan(0);
    expect((await backend(url)).opened).toBe(1);
    // Still syncing through the same Jazz.
    await guest.db.insert(app.todos, { title: "later", done: false }).wait({ tier: "global" });

    closed = true;
    await session.close();
    await linkClosed(url);
    expect(await (await ok(url, "/todos")).json()).toEqual(["from a browser", "later"]);
  });

  it("stays open while the app holds a subscription on jazz.db", async () => {
    const { url } = await worker();
    await ok(url, "/test/subscribe", "");
    await sleep(IDLE_CLOSE_MS * 6);
    expect(await coreSockets(url)).toBeGreaterThan(0);
    expect((await backend(url)).opened).toBe(1);

    await ok(url, "/test/unsubscribe", "");
    await linkClosed(url);
  });

  it("stays open while the app holds an open transaction, which then commits", async () => {
    const { url } = await worker();
    await ok(url, "/test/begin", "in a transaction");
    await sleep(IDLE_CLOSE_MS * 6);
    expect(await coreSockets(url)).toBeGreaterThan(0);
    expect((await backend(url)).opened).toBe(1);

    await ok(url, "/test/commit", "");
    await linkClosed(url);
    expect(await (await ok(url, "/todos")).json()).toEqual(["in a transaction"]);
  });

  /** No Jazz opened while another was still closing. */
  function noOpenDuringClose(timeline: string[]) {
    let closing = 0;
    for (const event of timeline) {
      if (event === "close-start") closing += 1;
      else if (event === "close-end") closing -= 1;
      else expect(closing, timeline.join(" ")).toBe(0);
    }
  }

  it("holds a request that arrives during a close until the close has finished", async () => {
    const { url } = await worker();
    await ok(url, "/todos", "first");
    // The worker holds each close back for half a second.
    await vi.waitFor(async () => expect((await backend(url)).timeline.at(-1)).toBe("close-start"), {
      timeout: 10_000,
      interval: 20,
    });
    expect(await (await ok(url, "/todos")).json()).toEqual(["first"]);
    const { timeline } = await backend(url);
    expect(timeline).toEqual(["open", "close-start", "close-end", "open"]);
  });

  it("opens a new Jazz after the app closed its own", async () => {
    const { url } = await worker();
    await ok(url, "/todos", "kept");
    await ok(url, "/test/close", "");
    expect(await (await ok(url, "/todos")).json()).toEqual(["kept"]);
    const { opened, timeline } = await backend(url);
    expect(opened).toBe(2);
    noOpenDuringClose(timeline);
    await linkClosed(url);
  });

  it("serves requests that arrive while it closes", async () => {
    const { url } = await worker();
    const titles: string[] = [];
    // Requests around the idle delay: some land on an open Jazz, some on
    // one closing, which they wait for, then on a new one.
    for (let i = 0; i < 12; i += 1) {
      await sleep(IDLE_CLOSE_MS + (i % 4) * 60 - 60);
      const title = `t${String(i).padStart(2, "0")}`;
      await ok(url, "/todos", title);
      titles.push(title);
      expect(await (await ok(url, "/todos")).json()).toEqual(titles);
    }
    const { opened, timeline } = await backend(url);
    expect(opened).toBeGreaterThan(1);
    noOpenDuringClose(timeline);
    await linkClosed(url);
  });
});
