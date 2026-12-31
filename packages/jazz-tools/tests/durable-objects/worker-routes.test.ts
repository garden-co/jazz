// A Worker serves createJazz's routes itself, request by request: browser
// sockets, API routes and thin transactions in whichever isolate takes the
// request, and only HTTP stream sessions in the `JazzBackend` object, since
// a stream's later requests must reach the instance that opened it.
import { join } from "node:path";
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { createJazzClient } from "../../src/backend/index.js";
import { testPermissions } from "../../src/testing/index.js";
import { app } from "./backend-app.generated.js";
import { bundleWorker } from "./bundle.js";
import { hostBuilt } from "./host.js";
import { startDurableObjectCore, type DurableObjectCore } from "./harness.js";

/** The header backend-worker.ts's `JazzBackend` object marks its answers with. */
const SERVED_BY_OBJECT = "x-test-served-by-backend-object";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

describe.skipIf(!hostBuilt && !process.env.CI)("createJazz served by a Worker", () => {
  let script: string;
  beforeAll(async () => {
    script = await bundleWorker(join(__dirname, "backend-worker.ts"));
  });

  async function worker(bindings?: Record<string, string>): Promise<DurableObjectCore> {
    const started = await startDurableObjectCore({ script, backend: true, bindings });
    cleanups.push(() => started.dispose());
    return started;
  }

  /** A device account syncing through the Worker's `/jazz`. */
  async function guestOf(url: string, appId: string) {
    const session = await createJazzClient({
      appId,
      app,
      permissions: testPermissions(app, {
        format: 1,
        tables: { todos: { read: "true", insert: "true" } },
      } as never),
      serverUrl: `${url}/jazz`,
      driver: { type: "memory" },
      initial: "device",
    } as never);
    cleanups.push(() => session.close());
    return session.getSnapshot().client!;
  }

  /** Make `url` this test's page origin, so its client may fall back to the HTTP stream. */
  function onPageOf(url: string) {
    const previous = (globalThis as { location?: unknown }).location;
    (globalThis as { location?: unknown }).location = { host: new URL(url).host, href: `${url}/` };
    cleanups.push(async () => {
      (globalThis as { location?: unknown }).location = previous;
    });
  }

  it("serves sockets and routes in the Worker, a client per request, across requests", async () => {
    const { url } = await worker();
    const appId = await (await fetch(`${url}/app-id`)).text();
    const guest = await guestOf(url, appId);
    // The socket stays open across the requests below, each of which opens
    // and closes its own client of the same Jazz.
    await guest.db.insert(app.todos, { title: "socket", done: false }).wait({ tier: "global" });
    for (const title of ["one", "two", "three"]) {
      const posted = await fetch(`${url}/todos`, { method: "POST", body: title });
      expect(posted.status, await posted.clone().text()).toBe(200);
    }
    const [listed, again] = await Promise.all([fetch(`${url}/todos`), fetch(`${url}/todos`)]);
    expect(await listed.json()).toEqual(["one", "socket", "three", "two"]);
    expect(await again.json()).toEqual(["one", "socket", "three", "two"]);
    // The guest's socket still syncs what the routes wrote.
    await expect
      .poll(async () => (await guest.db.all(app.todos)).map((todo) => todo.title).sort())
      .toEqual(["one", "socket", "three", "two"]);

    // Jazz's routes other than the stream are the Worker's own.
    const schemas = await fetch(`${url}/jazz/apps/${appId}/schemas`);
    expect(schemas.headers.get(SERVED_BY_OBJECT)).toBeNull();
  });

  it("syncs over the HTTP stream through the JazzBackend object when upgrades are refused", async () => {
    const { url } = await worker({ TEST_REFUSE_UPGRADES: "1" });
    const appId = await (await fetch(`${url}/app-id`)).text();
    onPageOf(url);
    const guest = await guestOf(url, appId);
    await guest.db
      .insert(app.todos, { title: "over the stream", done: false })
      .wait({ tier: "global" });
    expect(await (await fetch(`${url}/todos`)).json()).toEqual(["over the stream"]);

    // A stream opens, and is answered, in the object.
    const opened = await fetch(`${url}/jazz/apps/${appId}/stream`, { method: "POST" });
    expect(opened.headers.get(SERVED_BY_OBJECT)).toBe("1");
    await opened.body?.cancel();
  });

  it("names the missing JAZZ_BACKEND binding when a stream session can't be routed", async () => {
    const core = await startDurableObjectCore({ script });
    cleanups.push(() => core.dispose());
    const appId = await (await fetch(`${core.url}/app-id`)).text();
    const response = await fetch(`${core.url}/jazz/apps/${appId}/stream`, { method: "POST" });
    expect(response.status).toBe(500);
    // Routes outside the stream don't need it.
    expect((await fetch(`${core.url}/todos`, { method: "POST", body: "fine" })).status).toBe(200);
  });
});
