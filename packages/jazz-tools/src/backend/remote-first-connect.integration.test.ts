import { randomUUID } from "node:crypto";
import { afterEach, describe, expect, it } from "vitest";
import { testApp } from "../testing/index.js";
import { startLocalJazzServer } from "../dev/dev-server.js";
import { networkTransport, type CoreTransport, type CoreWebSocket } from "./core-transport.js";
import { createJazz, remote, type Jazz } from "./index.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

const app = testApp({ tables: { todos: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { todos: { read: "true", insert: "true" } } };

/**
 * A socket to the core that stays connecting until `thaw()`, then reports
 * what a process frozen mid-connect sees when it thaws: `open`, `error` and
 * `close 1006`, all at once.
 */
function frozenMidConnect(): CoreWebSocket & { thaw(): void } {
  const listeners = new Map<string, Array<(event?: any) => void>>();
  const emit = (type: string, event?: unknown) => {
    for (const listener of listeners.get(type) ?? []) listener(event);
  };
  const socket = {
    binaryType: "arraybuffer",
    readyState: 0,
    send() {},
    close() {},
    addEventListener(type: string, listener: (event?: any) => void) {
      listeners.set(type, [...(listeners.get(type) ?? []), listener]);
    },
    thaw() {
      socket.readyState = 1;
      emit("open");
      socket.readyState = 3;
      emit("error");
      emit("close", { code: 1006, reason: "" });
    },
  };
  return socket as CoreWebSocket & { thaw(): void };
}

/** The network, except that the first `frozen` sockets are frozen mid-connect. */
function transportFreezingFirst(frozen: number) {
  const network = networkTransport();
  const sockets: Array<ReturnType<typeof frozenMidConnect>> = [];
  let opened = 0;
  const transport: CoreTransport = {
    fetch: (url, init) => network.fetch(url, init),
    openWebSocket(url, headers) {
      opened += 1;
      if (sockets.length >= frozen) return network.openWebSocket(url, headers);
      const socket = frozenMidConnect();
      sockets.push(socket);
      return socket;
    },
  };
  return {
    transport,
    sockets,
    get opened() {
      return opened;
    },
  };
}

async function openDb(jazz: Jazz) {
  const client = await jazz.createClient();
  cleanups.push(() => client.close({ timeoutMs: 0 }));
  return client.db;
}

const settle = <T>(promise: Promise<T>) =>
  promise.then(
    (value) => ({ ok: true as const, value }),
    (error: unknown) => ({ ok: false as const, error: String((error as Error)?.message ?? error) }),
  );

async function until(check: () => boolean, ms = 10_000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe("remote(): a first connection that drops", () => {
  it("keeps every call waiting on it waiting while the link retries, instead of failing them all", async () => {
    const appId = randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    const net = transportFreezingFirst(1);
    const jazz = createJazz({
      app,
      permissions,
      store: remote({ url: core.url, appId, secret: core.adminSecret, transport: net.transport }),
    });
    cleanups.push(() => jazz.close());

    // Calls made while the first connection is still connecting (requests
    // whose function froze before the socket opened) all wait on it.
    const opening = openDb(jazz);
    const calls = [
      settle(opening.then((db) => db.all(app.todos))),
      settle(opening.then((db) => db.all(app.todos))),
      settle(
        opening.then((db) => db.insert(app.todos, { title: "kept" }).wait({ tier: "global" })),
      ),
    ];
    await until(() => net.sockets.length === 1);

    // The thaw: the socket reports open, error and close 1006 together.
    net.sockets[0]!.thaw();

    const results = await Promise.all(calls);
    expect(results.map((result) => (result.ok ? "ok" : result.error))).toEqual(["ok", "ok", "ok"]);
    // The link retried on a fresh socket, which answered them.
    expect(net.opened).toBeGreaterThanOrEqual(2);
    expect((await (await opening).all(app.todos)).map((todo) => todo.title)).toEqual(["kept"]);
  }, 60_000);

  it("still fails the calls waiting on it once the core stays unreachable past the outage report", async () => {
    const appId = randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    // Every socket drops before it is admitted.
    const net = transportFreezingFirst(Number.POSITIVE_INFINITY);
    const thawing = setInterval(() => {
      for (const socket of net.sockets) if (socket.readyState === 0) socket.thaw();
    }, 20);
    cleanups.push(async () => clearInterval(thawing));
    const jazz = createJazz({
      app,
      permissions,
      store: remote({ url: core.url, appId, secret: core.adminSecret, transport: net.transport }),
    });
    cleanups.push(() => jazz.close());

    const started = Date.now();
    const result = await settle(openDb(jazz).then((db) => db.all(app.todos)));
    expect(result).toEqual({
      ok: false,
      error: "websocket closed (code=1006, reason=connection to the core failed)",
    });
    // It followed the retries, then failed when the outage was published
    // (7.5 s of failures), not on the first drop.
    expect(net.opened).toBeGreaterThan(2);
    expect(Date.now() - started).toBeGreaterThan(5_000);
  }, 60_000);

  it("still fails the calls waiting on it when the core refuses the credential", async () => {
    const appId = randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    const jazz = createJazz({
      app,
      permissions,
      store: remote({ url: core.url, appId, secret: "x".repeat(40) }),
    });
    cleanups.push(() => jazz.close());
    const started = Date.now();
    const result = await settle(openDb(jazz).then((db) => db.all(app.todos)));
    expect(result.ok).toBe(false);
    expect(Date.now() - started).toBeLessThan(5_000);
  }, 60_000);
});
