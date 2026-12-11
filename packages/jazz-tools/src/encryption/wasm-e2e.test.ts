import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import { IDBFactory } from "fake-indexeddb";
import { app } from "../../tests/fixtures/encrypted/jazz.generated.js";
import permissions from "../../tests/fixtures/encrypted/jazz.permissions.json";
import { testApp } from "../testing/index.js";
import {
  createJazz,
  createJazzClient as createBackendClient,
  memory,
  type CreateJazzOptions,
} from "../backend/index.js";
import { createDb as createLocalFirstDb } from "../runtime/default-create-db.js";
import { isThinDb } from "../runtime/local-first-upgrade.js";
import type { AccountStore } from "../accounts/persistence.js";
import { openBrowserSessionCore as createJazzClient } from "../session/create-jazz-session.js";
import { browserPrivateStore } from "./browser-store.js";
import { encryptionStoreScope } from "./store-scope.js";
import {
  EncryptionNotDeclaredError,
  memoryPrivateStore,
  unreadableRows,
  type PrivateStore,
} from "./index.js";

// End to end on the browser-style client (the WebAssembly runtime, which Node,
// Deno, Bun and CLIs also use with a bearer) against a real server: the app
// signs its users in, so their accounts are the app's, not device accounts, and
// recover with a phrase rather than by their own secret. Each client opens its
// own runtime over a private store; a store shared by two clients is two tabs of
// one device.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
  vi.unstubAllGlobals();
});

/** The app's own sign-in: `Authorization: Bearer token-<user>`. */
function authenticate(request: Request) {
  const match = /^Bearer token-(\w+)$/.exec(request.headers.get("authorization") ?? "");
  return match ? { userId: match[1]!, expiresAt: Math.floor(Date.now() / 1000) + 3600 } : null;
}

const plainApp = testApp({ tables: { notes: { columns: { text: "string" } } } });

async function serve(
  served: Pick<CreateJazzOptions, "app" | "permissions"> = { app, permissions },
) {
  const jazz = await createJazz({ ...served, store: memory(), authenticate }).ready();
  cleanups.push(() => jazz.close());
  const server: Server = createServer((req, res) =>
    jazz.nodeHandler(req, res, () => {
      res.statusCode = 404;
      res.end();
    }),
  );
  await jazz.attach(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(
    () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(resolve);
      }),
  );
  // The keyless backend's own database: a client of its Jazz, closed before it.
  const backend = await createBackendClient({ ...served, jazz, driver: { type: "memory" } });
  cleanups.push(() => backend.close({ timeoutMs: 0 }));
  return {
    jazz,
    db: backend.db,
    serverUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/jazz`,
  };
}

function memoryStore(): AccountStore {
  let stored: string | null = null;
  return {
    read: async () => stored,
    update: async (transform) => void (stored = transform(stored)),
  };
}

/** Waits until `read` returns something. */
async function until<T>(read: () => Promise<T | undefined>, what: string, ms = 30_000): Promise<T> {
  const end = Date.now() + ms;
  for (;;) {
    let failure: unknown;
    const value = await read().catch((error) => {
      failure = error;
      return undefined;
    });
    if (value !== undefined) return value;
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}: ${String(failure)}`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}

/** A client of `user` with its own private store (or a shared one: a second tab). */
async function client(
  host: { serverUrl: string },
  user: string,
  options: { privateStore?: PrivateStore; accounts?: AccountStore; plain?: boolean } = {},
) {
  const session = await createJazzClient({
    serverUrl: host.serverUrl,
    store: options.accounts ?? memoryStore(),
    driver: { type: "memory" },
    bearer: () => `token-${user}`,
    async client() {
      return { createClient: createLocalFirstDb };
    },
    ...(options.plain
      ? {}
      : { encryption: { app, store: options.privateStore ?? memoryPrivateStore() } }),
  } as never);
  cleanups.push(() => session.close());
  // The local-first client replaces the thin one once it has loaded.
  await until(
    async () => (isThinDb(session.getSnapshot().client!.db) ? undefined : true),
    "the local-first client",
  );
  const live = session.getSnapshot().client!;
  return { session, db: live.db, account: live.session!.user! };
}

type Client = Awaited<ReturnType<typeof client>>;

/**
 * A copy of `store` (every scope it opened) without the account floors: the
 * keys a device kept, without the record that makes an honest runtime notice
 * its removal and wipe them.
 */
async function withoutFloors(store: ScopeRecordingStore): Promise<PrivateStore> {
  const copy = memoryPrivateStore();
  for (const scope of store.scopes) {
    const incarnation = await copy.openScope(scope);
    for (const doc of await store.list(scope)) {
      if (doc.startsWith("floor-")) continue;
      const found = await store.load(scope, doc);
      if (found) await copy.save(scope, incarnation, doc, found.bytes, null);
    }
  }
  return copy;
}

type ScopeRecordingStore = PrivateStore & { scopes: Set<string> };

/** A memory store that remembers which scopes were opened in it. */
function scopeRecordingStore(): ScopeRecordingStore {
  const store = memoryPrivateStore();
  const scopes = new Set<string>();
  return {
    ...store,
    scopes,
    openScope: (scope) => {
      scopes.add(scope);
      return store.openScope(scope);
    },
  };
}

async function makeProject(owner: Client, name: string) {
  const id = crypto.randomUUID();
  const self = await owner.db.encryption.members.row({ table: "projects", id }, owner.account);
  const written = await owner.db.transaction((tx) => {
    tx.insert(app.projects, { name, ownerId: owner.account }, { id });
    tx.insert(app.__e2ee_members, self);
  });
  await written.wait({ tier: "global" });
  return id;
}

/** The first device of an account, active, with a project and one encrypted task. */
async function firstDevice(host: { serverUrl: string }, user: string) {
  const first = await client(host, user);
  expect(await first.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");
  const project = await makeProject(first, "plans");
  await first.db.insert(app.tasks, { projectId: project, title: "kept" }).wait({ tier: "global" });
  await first.db.encryption.keys.deliver();
  return { first, project };
}

describe("encryption on the browser-style client, end to end", () => {
  it("wipes the device account's IndexedDB keys on sign-out with a memory replica", async () => {
    vi.stubGlobal("indexedDB", new IDBFactory());
    const scope = "memory-encrypted-sign-out";
    const session = await createJazzClient({
      scope,
      serverUrl: null,
      store: memoryStore(),
      driver: { type: "memory" },
      clearOnSignOut: true,
      client: async () => ({ createClient: createLocalFirstDb }),
      encryption: { app },
    });
    cleanups.push(() => session.close());
    const keyScope = encryptionStoreScope(scope, "dev", session.getSnapshot().account!.id);
    const keys = browserPrivateStore();
    expect(await keys.list(keyScope)).not.toEqual([]);
    await session.logout();
    expect(await keys.list(keyScope)).toEqual([]);
  });

  it("lists and removes a member through a handle taken while the session is thin", async () => {
    const host = await serve();
    const alice = await client(host, "alice");
    await alice.db.encryption.ready();
    const space = { table: "projects", id: await makeProject(alice, "plans") };
    const bob = await client(host, "bob");
    await bob.db.encryption.ready();
    const row = await alice.db.encryption.members.row(space, bob.account);
    await alice.db.insert(app.__e2ee_members, row).wait({ tier: "global" });

    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const session = await createJazzClient({
      serverUrl: host.serverUrl,
      store: memoryStore(),
      driver: { type: "memory" },
      bearer: () => "token-bob",
      encryption: { app, store: memoryPrivateStore() },
      async client() {
        await gate;
        return { createClient: createLocalFirstDb };
      },
    });
    cleanups.push(() => session.close());
    const thin = session.getSnapshot().client!.db;
    expect(isThinDb(thin)).toBe(true);
    const members = thin.encryption.members;
    const filter = members.where(space, bob.account);
    const removing = members.remove(space, bob.account);
    expect(await host.db.all(app.__e2ee_members.where(row))).toHaveLength(1);
    release();
    expect(await filter).toEqual(row);
    expect(await removing).toBe(1);
    expect(await host.db.all(app.__e2ee_members.where(row))).toEqual([]);
  }, 90_000);

  it("a second device of an app-sign-in account is approved with the challenge notice and the code, then reads", async () => {
    const host = await serve();
    const { first, project } = await firstDevice(host, "alice");
    const second = await client(host, "alice");
    expect(await second.db.encryption.ready({ timeoutMs: 30_000 })).toBe("awaiting-approval");
    // Nothing reads before approval.
    const challenged = new Promise<void>((resolve) =>
      second.db.encryption.onChallenge(() => resolve()),
    );

    const waiting = await until(async () => {
      const devices = await first.db.encryption.devices.list();
      return devices.find((device) => device.status === "waiting");
    }, "the new device to be listed as waiting");
    const approval = await first.db.encryption.devices.challenge(waiting.id);
    await challenged;
    const code = await second.db.encryption.devices.answer();
    expect(code).toMatch(/^\d{6}$/);
    const shown = await until(() => approval.code(), "the approving device's code");
    expect(shown).toBe(code);
    await expect(approval.approve("000000" === code ? "111111" : "000000")).rejects.toMatchObject({
      code: "approval-code-mismatch",
    });
    await approval.approve(code);
    expect(await second.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");

    const rows = await until(async () => {
      const found = await second.db.all(app.tasks.where({ projectId: project }), {
        tier: "remote",
      });
      return found.length > 0 ? found : undefined;
    }, "the approved device to read");
    expect(rows[0]!.title).toBe("kept");
    expect(
      (await first.db.encryption.devices.list()).filter((d) => d.status === "active"),
    ).toHaveLength(2);
  }, 120_000);

  it("after a lost device is removed, a new runtime of the remover rotates before its first write, and the removed device cannot read it", async () => {
    const host = await serve();
    const firstStore = memoryPrivateStore();
    const firstAccounts = memoryStore();
    const first = await client(host, "alice", {
      privateStore: firstStore,
      accounts: firstAccounts,
    });
    expect(await first.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");
    const project = await makeProject(first, "plans");
    await first.db
      .insert(app.tasks, { projectId: project, title: "kept" })
      .wait({ tier: "global" });

    // A second device, approved; it keeps its private store when it goes away.
    const lostStore = scopeRecordingStore();
    const lostAccounts = memoryStore();
    const lost = await client(host, "alice", { privateStore: lostStore, accounts: lostAccounts });
    expect(await lost.db.encryption.ready({ timeoutMs: 30_000 })).toBe("awaiting-approval");
    const lostId = await lost.db.encryption.deviceId();
    const challenged = new Promise<void>((resolve) =>
      lost.db.encryption.onChallenge(() => resolve()),
    );
    await until(async () => {
      const devices = await first.db.encryption.devices.list();
      return devices.find((device) => device.id === lostId && device.status === "waiting");
    }, "the new device to be listed as waiting");
    const approval = await first.db.encryption.devices.challenge(lostId);
    await challenged;
    const code = await lost.db.encryption.devices.answer();
    await until(() => approval.code(), "the approving device's code");
    await approval.approve(code);
    expect(await lost.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");
    const tasks = app.tasks.where({ projectId: project });
    await until(async () => {
      const rows = await lost.db.all(tasks, { tier: "remote" });
      return rows[0]?.title === "kept" ? rows : undefined;
    }, "the second device to read");
    await lost.session.close();

    // As BandChat does: every sign-in of the user ends, the device is removed,
    // and the remover signs in again, which opens a new runtime on its store.
    await host.jazz.revokeUser("alice");
    await first.db.encryption.devices.remove(lostId);
    await first.session.close();
    const reopened = await client(host, "alice", {
      privateStore: firstStore,
      accounts: firstAccounts,
    });
    expect(await reopened.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");
    const committed = await reopened.db.transaction((tx) => {
      tx.insert(app.tasks, { projectId: project, title: "after" });
    });
    await committed.wait({ tier: "global" });
    const written = await reopened.db.all(tasks, { tier: "remote" });
    expect(written.map((row) => row.title).sort()).toEqual(["after", "kept"]);
    const after = written.find((row) => row.title === "after")!.id;

    // The space rotated, to a version sealed to the account epoch the removal made.
    const table = (name: string) => (app as unknown as Record<string, never>)[name];
    const removals = (await host.db.all(table("__e2ee_public_account_successors"))) as {
      epochId: string;
      removedDeviceId: string | null;
    }[];
    const removal = removals.find((row) => row.removedDeviceId === lostId);
    expect(removal).toBeDefined();
    const successors = (await host.db.all(table("__e2ee_space_successors"))) as {
      identifier: string;
      authorEpochId: string;
    }[];
    expect(successors.filter((row) => row.identifier === project)).toMatchObject([
      { authorEpochId: removal!.epochId },
    ]);

    // The removed device comes back with the keys it kept. Its own runtime
    // finds at once that the account no longer has it, wipes its keys and
    // enrols again (see the end of this test), so whether a read through it
    // opens anything races that check. A copy of its store without the floors
    // it verified the account at is a device that kept every key and makes no
    // such check: the earlier task opens, the later one does not.
    const kept = await withoutFloors(lostStore);
    const thief = await client(host, "alice", { privateStore: kept, accounts: memoryStore() });
    const seen = await until(async () => {
      const rows = await thief.db.all(tasks, { tier: "remote" });
      const unreadable = unreadableRows(rows).map((row) => row.id);
      return rows.some((row) => row.title === "kept") && unreadable.includes(after)
        ? rows
        : undefined;
    }, "the removed device to read the earlier task and not the later one");
    expect(seen.map((row) => row.title)).toEqual(["kept"]);
    expect(unreadableRows(seen).map((row) => row.id)).toEqual([after]);
    await thief.session.close();

    // The removed device's own runtime, on the store it kept, enrols again
    // as a new device and reads neither task.
    const again = await client(host, "alice", { privateStore: lostStore, accounts: lostAccounts });
    await until(
      async () => ((await again.db.encryption.deviceId()) !== lostId ? true : undefined),
      "the removed device to enrol again",
    );
    const reenrolled = await until(async () => {
      const rows = await again.db.all(tasks, { tier: "remote" });
      return unreadableRows(rows).length === 2 ? rows : undefined;
    }, "the re-enrolled device to be sent both tasks");
    expect(reenrolled).toEqual([]);
  }, 120_000);

  it("an idle active device completes another device's removal request", async () => {
    const host = await serve();
    const first = (await client(host, "alice")).db.encryption;
    expect(await first.ready()).toBe("active");
    const phrase = first.recovery.create();
    await first.recovery.register(phrase);

    // No further calls on the first device. Its account watch drives the removal.
    const second = (await client(host, "alice")).db.encryption;
    expect(await second.ready()).toBe("awaiting-approval");
    expect(await second.recovery.restore(phrase)).toBe("active");
    const oldId = await second.deviceId();
    await second.devices.requestRemoval();

    await until(
      async () => ((await second.deviceId()) !== oldId ? true : undefined),
      "a new device ID",
    );
    await expect(second.devices.list()).rejects.toMatchObject({ code: "device-not-active" });
  }, 90_000);

  it("a new device with no other device recovers with the phrase", async () => {
    const host = await serve();
    const { first, project } = await firstDevice(host, "alice");
    const phrase = first.db.encryption.recovery.create();
    expect(phrase.split(" ")).toHaveLength(24);
    await first.db.encryption.recovery.register(phrase);
    expect((await first.db.encryption.recovery.list()).length).toBe(1);
    // Every device is gone; a new one has only the phrase.
    await first.session.close();
    const fresh = await client(host, "alice");
    expect(await fresh.db.encryption.ready({ timeoutMs: 30_000 })).toBe("awaiting-approval");
    // A different phrase does not recover.
    await expect(
      fresh.db.encryption.recovery.restore(fresh.db.encryption.recovery.create()),
    ).rejects.toThrow();
    expect(await fresh.db.encryption.recovery.restore(phrase)).toBe("active");
    const rows = await until(async () => {
      const found = await fresh.db.all(app.tasks.where({ projectId: project }), { tier: "remote" });
      return found.length > 0 ? found : undefined;
    }, "the recovered device to read");
    expect(rows[0]!.title).toBe("kept");
  }, 120_000);

  it("a device and its recovery key publish post-quantum keys, and a restore on a new device publishes too", async () => {
    const host = await serve();
    const { first, project } = await firstDevice(host, "alice");
    const phrase = first.db.encryption.recovery.create();
    await first.db.encryption.recovery.register(phrase);
    // The recovery key's post-quantum keys go in after its registration.
    await until(async () => {
      const [root] = await first.db.encryption.recovery.list();
      return root?.postQuantum === true ? true : undefined;
    }, "the recovery key to publish");
    await until(async () => {
      const counts = await host.jazz.encryption.keyCounts();
      return counts.total === 1 && counts.published === 1 ? true : undefined;
    }, "the first device to publish");

    // Every device is gone; the phrase approves a new one, which publishes.
    await first.session.close();
    const fresh = await client(host, "alice");
    expect(await fresh.db.encryption.ready({ timeoutMs: 30_000 })).toBe("awaiting-approval");
    expect(await fresh.db.encryption.recovery.restore(phrase)).toBe("active");
    expect(await fresh.db.encryption.recovery.list()).toEqual([
      expect.objectContaining({ postQuantum: true }),
    ]);
    await until(async () => {
      const counts = await host.jazz.encryption.keyCounts();
      return counts.published >= 1 && counts.unpublished === 0 ? true : undefined;
    }, "the restored device to publish");
    const rows = await until(async () => {
      const found = await fresh.db.all(app.tasks.where({ projectId: project }), { tier: "remote" });
      return found.length > 0 ? found : undefined;
    }, "the restored device to read");
    expect(rows[0]!.title).toBe("kept");
  }, 120_000);

  it("two tabs of one device share one identity and one state, and both read and write", async () => {
    const host = await serve();
    const privateStore = memoryPrivateStore();
    const accounts = memoryStore();
    const [one, two] = await Promise.all([
      client(host, "alice", { privateStore, accounts }),
      client(host, "alice", { privateStore, accounts }),
    ]);
    // Both verify at once: one device is made, not two.
    const [a, b] = await Promise.all([
      one.db.encryption.ready({ timeoutMs: 30_000 }),
      two.db.encryption.ready({ timeoutMs: 30_000 }),
    ]);
    expect([a, b]).toEqual(["active", "active"]);
    expect(await one.db.encryption.deviceId()).toBe(await two.db.encryption.deviceId());
    const devices = await one.db.encryption.devices.list();
    expect(devices).toHaveLength(1);

    const project = await makeProject(one, "shared");
    await one.db
      .insert(app.tasks, { projectId: project, title: "from one" })
      .wait({ tier: "global" });
    await two.db
      .insert(app.tasks, { projectId: project, title: "from two" })
      .wait({ tier: "global" });
    for (const tab of [one, two]) {
      const rows = await until(async () => {
        const found = await tab.db.all(app.tasks.where({ projectId: project }), { tier: "remote" });
        return found.length > 1 ? found : undefined;
      }, "a tab to read both tasks");
      expect(rows.map((row) => row.title).sort()).toEqual(["from one", "from two"]);
    }
    // Both tabs run the delivery pass at once: harmless.
    await Promise.all([one.db.encryption.keys.deliver(), two.db.encryption.keys.deliver()]);
  }, 120_000);

  it("the store survives a reload: the same device, no new enrolment, and its rows read", async () => {
    const host = await serve();
    const privateStore = memoryPrivateStore();
    const accounts = memoryStore();
    const first = await client(host, "alice", { privateStore, accounts });
    expect(await first.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");
    const device = await first.db.encryption.deviceId();
    const project = await makeProject(first, "plans");
    await first.db
      .insert(app.tasks, { projectId: project, title: "before reload" })
      .wait({ tier: "global" });
    await first.session.close();
    const again = await client(host, "alice", { privateStore, accounts });
    expect(await again.db.encryption.ready({ timeoutMs: 30_000 })).toBe("active");
    expect(await again.db.encryption.deviceId()).toBe(device);
    const rows = await until(async () => {
      const found = await again.db.all(app.tasks.where({ projectId: project }), { tier: "remote" });
      return found.length > 0 ? found : undefined;
    }, "the reloaded device to read");
    expect(rows[0]!.title).toBe("before reload");
  }, 120_000);

  it("a plain app is unaffected: no runtime, writes as before, and db.encryption says so", async () => {
    const host = await serve({
      app: plainApp,
      permissions: { format: 1, tables: { notes: { read: "true", insert: "true" } } },
    });
    const session = await createJazzClient({
      serverUrl: host.serverUrl,
      store: memoryStore(),
      driver: { type: "memory" },
      bearer: () => "token-alice",
      async client() {
        return { createClient: createLocalFirstDb };
      },
    } as never);
    cleanups.push(() => session.close());
    await until(
      async () => (isThinDb(session.getSnapshot().client!.db) ? undefined : true),
      "the local-first client",
    );
    const { db } = session.getSnapshot().client!;
    const note = await db.insert(plainApp.notes, { text: "hello" }).wait({ tier: "global" });
    expect(note.text).toBe("hello");
    expect(() => db.encryption.ready()).toThrow(EncryptionNotDeclaredError);
  }, 60_000);
});
