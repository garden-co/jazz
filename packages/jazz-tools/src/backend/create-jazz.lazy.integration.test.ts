import { randomUUID } from "node:crypto";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { testApp } from "../testing/index.js";
import { createJazz, memory, files, sqlite, type Jazz } from "./index.js";
import type { AppPermissionsFile } from "./create-jazz.js";

// `createJazz` at a module's top level: it opens nothing until first use,
// and a later call for the same store (a hot reload) reuses its core.

const app = testApp({
  tables: { todos: { columns: { title: "string", owner: "uuid" } } },
});
const permissions = {
  format: 1,
  tables: { todos: { read: "owner = session.user", insert: "owner = session.user" } },
};

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  vi.restoreAllMocks();
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

/** Move the clock `ms` on, for a backoff to pass. */
function later(ms: number): void {
  const now = Date.now.bind(Date);
  vi.spyOn(Date, "now").mockImplementation(() => now() + ms);
}

async function tempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "jazz-lazy-"));
  cleanups.push(() => rm(dir, { recursive: true, force: true }));
  return join(dir, "store");
}

function clientOf(jazz: Jazz, rules: AppPermissionsFile = permissions) {
  return jazz.createClient({ app, permissions: rules });
}

const as = (userId: string) => (_request: Request) => ({
  userId,
  expiresAt: Math.floor(Date.now() / 1000) + 3600,
});

describe("createJazz, opened on first use", () => {
  it("opens one core per store and process, and a later call swaps in its options", async () => {
    const path = await tempDir();
    const request = new Request("http://app.test/api");
    const first = createJazz({
      app,
      permissions,
      store: sqlite({ path, blobs: files() }),
      authenticate: as("alice"),
    });
    cleanups.push(() => first.close());
    const alice = await first.createAccountFor("alice");
    await expect(first.sessionFor(request)).resolves.toMatchObject({ user: alice });
    const appId = first.appId;

    // A hot reload evaluates the module again: the same store, new options.
    const reloaded = createJazz({
      app,
      permissions,
      store: sqlite({ path, blobs: files() }),
      authenticate: as("bob"),
      basePath: "/api/jazz",
    });
    expect(reloaded).toBe(first);
    expect(reloaded.basePath).toBe("/api/jazz");
    const bob = await reloaded.createAccountFor("bob");
    await expect(reloaded.sessionFor(request)).resolves.toMatchObject({ user: bob });
    expect(bob).not.toBe(alice);
    expect(reloaded.appId).toBe(appId);
    // A client opened on it reaches the same core.
    const client = await clientOf(reloaded);
    const owner = randomUUID();
    await client.db.insert(app.todos, { title: "after reload", owner }).wait({ tier: "global" });
    expect(await client.db.all(app.todos.where({ owner }))).toHaveLength(1);
    await client.close();

    // New permissions apply to the next use: the user may no longer insert.
    const noInserts = { format: 1, tables: { todos: { read: "owner = session.user" } } };
    const asBob = (store: ReturnType<typeof sqlite>, rules: AppPermissionsFile) =>
      createJazz({ app, permissions: rules, store, authenticate: as("bob") });
    const insertAsBob = async (rules: AppPermissionsFile) => {
      const jazz = asBob(sqlite({ path, blobs: files() }), rules);
      const client = await jazz.createClient({ app, permissions: rules });
      try {
        const session = await jazz.sessionFor(request);
        return await (
          await client.forUser(session!)
        )
          .insert(app.todos, { title: "bob's", owner: bob! })
          .wait({ tier: "global" });
      } finally {
        await client.close();
      }
    };
    await expect(insertAsBob(permissions)).resolves.toBeTruthy();
    await expect(insertAsBob(noInserts)).rejects.toThrow();
    await expect(insertAsBob(permissions)).resolves.toBeTruthy();

    // Settings that would need another core are refused while it is open.
    expect(() =>
      createJazz({ app, permissions, store: sqlite({ path, blobs: "sqlite" }) }),
    ).toThrow(/already open in this process with other store settings/);

    // Closed, the next call opens the store again.
    await first.close();
    await expect(first.ready()).rejects.toThrow(/was closed/);
    const again = createJazz({ app, permissions, store: sqlite({ path, blobs: files() }) });
    cleanups.push(() => again.close());
    expect(again).not.toBe(first);
    expect((await again.ready()).appId).toBe(appId);
  }, 60_000);

  it("drains hosted clients before closing the core and joins an explicit close", async () => {
    const path = await tempDir();
    const open = () => createJazz({ app, permissions, store: sqlite({ path, blobs: files() }) });
    const jazz = open();
    cleanups.push(() => jazz.close());
    const [first, second, early] = await Promise.all([
      jazz.createClient(),
      jazz.createClient(),
      jazz.createClient(),
    ]);
    await early.close();
    await expect(first.close({ timeoutMs: -1 })).rejects.toThrow(/timeoutMs/);
    const owner = await jazz.createAccountFor("alice");
    const scoped = await first.forUser({ userId: "alice" });
    scoped.insert(app.todos, { title: "scoped", owner });
    second.db.insert(app.todos, { title: "system", owner });
    const closing = second.close();
    expect(second.close()).toBe(closing);
    await jazz.close();
    await closing;
    for (const client of [first, second, early]) {
      expect(client.getSnapshot().status).toBe("closed");
      await client.close();
    }
    expect(() => scoped.insert(app.todos, { title: "too late", owner })).toThrow(
      /closed|shut down/,
    );
    await expect(jazz.createClient()).rejects.toThrow(/closed/);
    const reopened = open();
    cleanups.push(() => reopened.close());
    const reader = await reopened.createClient();
    const rows = await reader.db.all(app.todos.where({ owner }), { tier: "remote" });
    expect(rows.map((row) => row.title).sort()).toEqual(["scoped", "system"]);
  });

  it("includes a client still opening when shutdown starts", async () => {
    const jazz = await createJazz({ app, permissions, store: memory() }).ready();
    cleanups.push(() => jazz.close());
    let started!: () => void;
    const starting = new Promise<void>((resolve) => {
      started = resolve;
    });
    const opening = jazz.createClient({
      get driver() {
        started();
        return { type: "memory" as const };
      },
    });
    await starting;
    await jazz.close();
    expect((await opening).getSnapshot().status).toBe("closed");
  });

  it("reports lost writes after closing the other clients and releasing the store", async () => {
    const path = await tempDir();
    const open = () => createJazz({ app, permissions, store: sqlite({ path, blobs: files() }) });
    const jazz = open();
    cleanups.push(() => jazz.close());
    const offline = await jazz.createClient();
    const online = await jazz.createClient();
    await offline.db.disconnect();
    const owner = randomUUID();
    offline.db.insert(app.todos, { title: "lost", owner });
    online.db.insert(app.todos, { title: "saved", owner });
    await expect(jazz.close()).rejects.toThrow(/closed with 1 write/);
    expect(offline.getSnapshot().status).toBe("closed");
    expect(online.getSnapshot().status).toBe("closed");
    const reopened = open();
    cleanups.push(() => reopened.close());
    const reader = await reopened.createClient();
    expect(await reader.db.all(app.todos.where({ owner }), { tier: "remote" })).toMatchObject([
      { title: "saved" },
    ]);
  }, 20_000);

  it("opens the store once for concurrent first uses, and once more after a close", async () => {
    const path = await tempDir();
    const request = new Request("http://app.test/api");
    const jazz = createJazz({
      app,
      permissions,
      store: sqlite({ path, blobs: files() }),
      authenticate: as("a"),
    });
    // Two cores on one directory would fail on its lock: these share one.
    const [ready, client, account, other] = await Promise.all([
      jazz.ready(),
      jazz.createClient(),
      jazz.createAccountFor("a"),
      createJazz({
        app,
        permissions,
        store: sqlite({ path, blobs: files() }),
        authenticate: as("a"),
      }).ready(),
    ]);
    expect(other).toBe(ready);
    expect(await client.db.all(app.todos.where({ owner: randomUUID() }))).toEqual([]);
    expect(account).toBeTruthy();
    await expect(jazz.sessionFor(request)).resolves.toMatchObject({ user: account });
    await client.close();
    // A createJazz while the close runs waits for it, not for a held lock.
    const closing = jazz.close();
    const next = createJazz({ app, permissions, store: sqlite({ path, blobs: files() }) });
    cleanups.push(() => next.close());
    expect(next).not.toBe(jazz);
    const [opened] = await Promise.all([next.ready(), closing]);
    expect(opened.appId).toBe(ready.appId);
  }, 60_000);

  it("keeps its clients working across a reload, and lets their writes in flight finish", async () => {
    const path = await tempDir();
    const request = new Request("http://app.test/api");
    const rules = () => ({
      format: 1,
      tables: { todos: { read: "owner = session.user", insert: "owner = session.user" } },
    });
    const jazz = createJazz({
      app,
      permissions: rules(),
      store: sqlite({ path, blobs: files() }),
      authenticate: as("a"),
    });
    cleanups.push(() => jazz.close());
    const owner = randomUUID();
    const user = await jazz.createAccountFor("a");
    const client = await clientOf(jazz, rules());
    const userDb = await client.forUser((await jazz.sessionFor(request))!);
    const inFlight = client.db.insert(app.todos, { title: "in flight", owner });

    // A hot reload rebuilds equal permissions: the same bundle, the same session.
    createJazz({
      app,
      permissions: rules(),
      store: sqlite({ path, blobs: files() }),
      authenticate: as("a"),
    });
    await jazz.ready();
    await inFlight.wait({ tier: "global" });
    await userDb.insert(app.todos, { title: "same bundle", owner: user }).wait({ tier: "global" });

    // Changed permissions publish another bundle: what the client had in
    // flight, and a db a request still holds, still finish.
    const pending = client.db.insert(app.todos, { title: "across bundles", owner });
    const changed = {
      format: 1,
      tables: {
        todos: {
          read: "owner = session.user",
          insert: "owner = session.user",
          update: "owner = session.user",
        },
      },
    };
    createJazz({
      app,
      permissions: changed,
      store: sqlite({ path, blobs: files() }),
      authenticate: as("a"),
    });
    await jazz.ready();
    await pending.wait({ tier: "global" });
    await userDb.insert(app.todos, { title: "old bundle", owner: user }).wait({ tier: "global" });
    expect(
      (await client.db.all(app.todos.where({ owner }))).map((todo) => todo.title).sort(),
    ).toEqual(["across bundles", "in flight"]);
    // A new user's db on the old bundle is refused: the client must open
    // with the permissions the Jazz publishes now.
    await expect(client.forUser({ userId: "a" })).rejects.toThrow(/bundle_mismatch|not the ones/);
    const current = await clientOf(jazz, changed);
    await (
      await current.forUser({ userId: "a" })
    )
      .insert(app.todos, { title: "new bundle", owner: user })
      .wait({ tier: "global" });
  }, 60_000);

  it("keeps memory stores apart, and retries an open that failed after a backoff", async () => {
    const one = createJazz({ app, permissions, store: memory() });
    const two = createJazz({ app, permissions, store: memory() });
    cleanups.push(
      () => one.close(),
      () => two.close(),
    );
    expect(one).not.toBe(two);
    expect((await one.ready()).appId).not.toBe((await two.ready()).appId);

    const store = sqlite({ path: await tempDir(), blobs: files() });
    const failure = new Error("temporary core open failure");
    const open = vi.spyOn(store, "open").mockRejectedValueOnce(failure);
    const jazz = createJazz({ app, permissions, store });
    cleanups.push(() => jazz.close());
    await expect(jazz.ready()).rejects.toThrow(failure.message);
    await expect(jazz.createClient()).rejects.toThrow(failure.message);
    await expect(jazz.ready()).rejects.toThrow(failure.message);
    expect(open).toHaveBeenCalledTimes(1);
    later(2_000);
    await jazz.ready();
    expect(open).toHaveBeenCalledTimes(2);
  }, 60_000);

  it("serves requests before it has opened, and leaves other routes alone", async () => {
    const path = await tempDir();
    const jazz: Jazz = createJazz({ app, permissions, store: sqlite({ path, blobs: files() }) });
    cleanups.push(() => jazz.close());
    const server: Server = createServer((req, res) =>
      jazz.nodeHandler(req, res, () => {
        res.statusCode = 404;
        res.end("app route");
      }),
    );
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    cleanups.push(() => new Promise((resolve) => server.close(resolve)));
    const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

    // An app route passes on without opening the store.
    const other = await fetch(`${origin}/elsewhere`);
    expect(await other.text()).toBe("app route");
    await expect(readdir(path)).rejects.toThrow(/ENOENT/);

    // A Jazz route opens it and is answered.
    const answered = await fetch(`${origin}/jazz/apps/any/schemas`);
    expect(await answered.text()).not.toBe("app route");
    expect(jazz.appId).toMatch(/^[0-9a-f-]{36}$/);
    expect(await readdir(path)).toContain("app-id");
  }, 60_000);
});
