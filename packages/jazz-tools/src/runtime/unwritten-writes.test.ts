import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import {
  cleanUpTestApp,
  memoryTestAccountStore,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";
import { memoryPrivateStore } from "../encryption/index.js";
import { WriteWaitTimeoutError } from "./client.js";
import type { Db } from "./db.js";
import type { NativeRuntimeAdapter } from "./native-runtime/native-runtime-adapter.js";

// A device's first encrypted write in a new space waits until its key is made,
// and is stored only then. Until it is, or failed, it counts as an upload.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  vi.restoreAllMocks();
  await cleanUpTestApp(cleanups);
});

const app = testApp({
  tables: {
    rooms: {
      columns: { name: "string" },
    },
    messages: {
      columns: { roomId: "uuid", text: "bytes" },
      relations: { room: { rel: "rooms", column: "roomId" } },
      encryption: { space: "roomId", scope: "rooms", columns: { text: "string" } },
    },
    notes: { columns: { text: "string" } },
  },
});
const rooms = app.rooms as typeof app.rooms & { readonly _encryptionSpace: true };
const members = (app as unknown as Record<string, never>)["__e2ee_members"];
const member = "exists __e2ee_members(scopeId = table_id('rooms'), identifier = ";
const inRoom = `${member}this.roomId, accountId = session.user)`;
const permissions = {
  format: 1,
  tables: {
    rooms: {
      read: `${member}this.id, accountId = session.user)`,
      insert: "$createdBy.account = session.user",
      update: "$createdBy.account = session.user",
    },
    messages: { read: inRoom, insert: inRoom, update: inRoom },
    notes: { read: "true", insert: "true" },
  },
};
const GLOBAL = { tier: "global" } as const;

let host: Awaited<ReturnType<typeof serveEncryptedTestApp>>;
let device: Awaited<ReturnType<typeof openEncryptedTestDevice>>;
let db: Db;
let roomId: string;
/** Lets the key be made, or says that none comes. */
let answer: (how: "made" | "refused") => void;
/** The timers of 5 seconds that run, and those that look every 200 ms. */
let limits: Map<unknown, () => void>;
let looks: Set<unknown>;
/** Lets `ms` pass, at once: with the 5 seconds, their timers end. */
let expire: (ms?: number) => void;
let warnings: () => string[];

beforeEach(async () => {
  host = await serveEncryptedTestApp({ app, permissions }, cleanups);
  device = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  db = device.db;

  // The room itself has no key yet: its first message makes it.
  roomId = randomUUID();
  const self = await db.encryption.members.row({ table: "rooms", id: roomId }, account());
  const room = await db.transaction((tx) => {
    tx.insert(app.rooms, { name: "band" }, { id: roomId });
    tx.insert(members, self);
  });
  await room.wait(GLOBAL);

  const runtime = db.currentRuntime() as NativeRuntimeAdapter;
  const native = runtime["encryptionState"]!.native;
  const call = native.encryptionCall.bind(native);
  const answered = new Promise<"made" | "refused">((resolve) => (answer = resolve));
  vi.spyOn(native, "encryptionCall").mockImplementation(async (op, input) => {
    if (op !== "retryWrite") return call(op, input);
    return (await answered) === "made" ? call(op, input) : JSON.stringify("stop");
  });

  limits = new Map();
  looks = new Set();
  const { setTimeout: set, clearTimeout: clear } = globalThis;
  vi.spyOn(globalThis, "setTimeout").mockImplementation(((
    run: () => void,
    ms?: number,
    ...rest: unknown[]
  ) => {
    if (ms === 200) {
      const look = set(() => (looks.delete(look), run()), 20);
      looks.add(look);
      return look;
    }
    if (ms !== 5_000) return set(run, ms, ...rest);
    const timer = set(() => {}, 0);
    limits.set(timer, run);
    return timer;
  }) as typeof setTimeout);
  vi.spyOn(globalThis, "clearTimeout").mockImplementation((timer) => {
    limits.delete(timer);
    looks.delete(timer);
    clear(timer);
  });
  let passed = 0;
  const now = performance.now.bind(performance);
  vi.spyOn(performance, "now").mockImplementation(() => now() + passed);
  expire = (ms = 5_000) => {
    passed += ms;
    if (ms < 5_000) return;
    const runs = [...limits.values()];
    limits.clear();
    runs.forEach((run) => run());
  };
  const warned = vi.spyOn(console, "warn").mockImplementation(() => {});
  warnings = () =>
    warned.mock.calls.map(([text]) => String(text)).filter((t) => /encryption key/.test(t));
});

const account = () => device.session.getSnapshot().user!.accountId;
const pending = () => db.getSyncStatus().pendingUploads;
const say = (text: string) => db.insert(app.messages, { roomId, text });
const told = (work: Promise<unknown>) => {
  const seen: { how?: string } = {};
  work.then(
    () => (seen.how = "done"),
    () => (seen.how = "failed"),
  );
  return seen;
};
/** Everything that can happen without the key has happened. */
const idle = () => new Promise((resolve) => setTimeout(resolve, 50));

/** Contract: it counts at once, with those behind it, until the server has it. */
it("counts a write from the insert on, and those behind it", async () => {
  const counts: number[] = [];
  db.onSyncStatusChange(({ pendingUploads }) => counts.push(pendingUploads));
  const writes = [say("one"), say("two"), db.insert(app.notes, { text: "plain" })];
  expect(pending()).toBe(3);
  await vi.waitFor(() => expect(counts.at(-1)).toBe(3));
  expect(db.getSyncStatus().synced).toBe(false);
  expect(Date.now() - db.getSyncStatus().oldestPendingAt!).toBeLessThan(5_000);
  answer("made");
  await Promise.all(writes.map((write) => write.wait(GLOBAL)));
  await db.waitForSync();
  expect(pending()).toBe(0);
  await vi.waitFor(() => expect(counts.at(-1)).toBe(0));
});

/** Contract: just after the app starts, an update waits for its key's check, and counts too. */
it("counts an update made right after the client opened", async () => {
  answer("made");
  const stores = { accounts: memoryTestAccountStore(), privateStore: memoryPrivateStore() };
  const dataPath = `${await mkdtemp(`${tmpdir()}/e2ee-reopened-`)}/device`;
  const open = () =>
    openEncryptedTestDevice(host, { app, permissions, ...stores, dataPath }, cleanups);
  const bob = await open();
  await db.encryption.members.add(rooms, roomId, bob.account).wait(GLOBAL);
  const { id } = await say("one").wait(GLOBAL);
  const seen = async (from: Db) =>
    vi.waitFor(async () => {
      expect(await from.all(app.messages, { tier: "remote" })).toHaveLength(1);
    }, 10_000);
  await seen(bob.db);
  await bob.session.close();

  const { db: again } = await open();
  await seen(again);
  const update = again.update(app.messages, id, { text: "two" });
  expect(again.currentRuntime()!.unwrittenWrites!()).toHaveLength(1);
  expect(again.getSyncStatus().pendingUploads).toBe(1);
  await update.wait(GLOBAL);
  await again.waitForSync();
  expect(again.getSyncStatus().pendingUploads).toBe(0);
}, 30_000);

/** Contract: a write that got no key counts no longer, and nothing waits for it. */
it("no longer counts a write that was refused", async () => {
  const write = say("one");
  const behind = db.insert(app.notes, { text: "plain" });
  const syncing = db.waitForSync();
  answer("refused");
  await expect(syncing).rejects.toMatchObject({ reason: "key-pending" });
  // As with ordinary writes, it waits for the others before it says so.
  expect(pending()).toBe(0);
  await behind.wait(GLOBAL);
  await expect(write.wait(GLOBAL)).rejects.toMatchObject({ reason: "key-pending" });
  expect(pending()).toBe(0);
  await db.waitForSync();
  await device.session.signOut();
  expect(warnings()).toEqual([]);
});

/** Contract: closing ends the count with the write. */
it("no longer counts a write once the client closed", async () => {
  const write = say("one");
  await db.shutdown();
  await expect(write.wait(GLOBAL)).rejects.toThrow();
  expect(pending()).toBe(0);
});

/** Contract: `waitForSync` waits for the key, and `timeoutMs` ends the wait. */
it("waits for the key in waitForSync", async () => {
  const write = say("one");
  await expect(db.waitForSync({ timeoutMs: 20 })).rejects.toThrow(WriteWaitTimeoutError);
  const syncing = told(db.waitForSync());
  await idle();
  expect(syncing).toEqual({});
  answer("made");
  await db.waitForSync();
  await write.wait(GLOBAL);
  await vi.waitFor(() => expect(syncing.how).toBe("done"));
});

/** Contract: a transaction counts from its commit on, once, and not if rolled back. */
it("counts a transaction from its commit on", async () => {
  const rolledBack = db.beginTransaction();
  rolledBack.insert(app.messages, { roomId, text: "never" });
  expect(pending()).toBe(0);
  await rolledBack.rollback();
  expect(pending()).toBe(0);

  const tx = db.beginTransaction();
  tx.insert(app.messages, { roomId, text: "one" });
  tx.insert(app.messages, { roomId, text: "two" });
  expect(pending()).toBe(0);
  const committed = tx.commit();
  expect(pending()).toBe(1);

  const called = db.transaction((inner) => {
    inner.insert(app.messages, { roomId, text: "three" });
  });
  await idle();
  expect(pending()).toBe(2);
  answer("made");
  await Promise.all([committed.wait(GLOBAL), (await called).wait(GLOBAL)]);
  await db.waitForSync();
  expect(pending()).toBe(0);
});

/** Contract: a transaction whose callback throws leaves nothing to wait for. */
it("doesn't count a transaction whose callback threw", async () => {
  const thrown = db.transaction((tx) => {
    tx.insert(app.messages, { roomId, text: "never" });
    throw new Error("changed my mind");
  });
  await expect(thrown).rejects.toThrow("changed my mind");
  expect(pending()).toBe(0);
});

/** Contract: a sign-out waits for the key, and uploads what it was for. */
it("uploads a write whose key comes during the sign-out", async () => {
  const write = say("one");
  const stored = write.wait(GLOBAL);
  const signingOut = told(device.session.signOut());
  await idle();
  expect(signingOut).toEqual({});
  answer("made");
  await stored;
  await vi.waitFor(() => expect(signingOut.how).toBe("done"));
  expect(warnings()).toEqual([]);
});

/** Contract: a sign-out waits 5 seconds for a key, and says what is lost. */
it("ends a sign-out after 5 seconds without the key, with a warning", async () => {
  const write = say("one");
  say("two");
  const signingOut = device.session.signOut();
  await idle();
  expire();
  await signingOut;
  expect(warnings()).toEqual([expect.stringContaining("2 write(s)")]);
  await expect(write.wait({ tier: "local" })).rejects.toThrow();
});

/** Contract: a key that comes just after the 5 seconds changes nothing silently. */
it("uploads or reports a write whose key comes as the 5 seconds end", async () => {
  const stored = told(say("one").wait({ tier: "local" }));
  const signingOut = device.session.signOut();
  await idle();
  expire();
  answer("made");
  await signingOut;
  await idle();
  if (warnings().length === 0) expect(stored.how).toBe("done");
  else expect(stored.how).toBe("failed");
});

/** Contract: no timer is left once a sign-out ended or was given up: Node would stay up for it. */
it("leaves no timer behind", async () => {
  say("one");
  const givenUp = db.shutdown({ waitForSync: true });
  expect([limits.size, looks.size]).toEqual([1, 1]);
  db.abortGracefulShutdown();
  await expect(givenUp).rejects.toThrow();
  expect([limits.size, looks.size]).toEqual([0, 0]);

  answer("made");
  await db.waitForSync();
  const closing = db.shutdown({ waitForSync: true });
  expect([limits.size, looks.size]).toEqual([0, 1]);
  await closing;
  expect([limits.size, looks.size]).toEqual([0, 0]);
  expect(warnings()).toEqual([]);
});

/** Contract: the limit is for keys only: a write on its way isn't cut off. */
it("keeps waiting for an ordinary write that is still being sent", async () => {
  const connection = db["connection"];
  const wait = connection.waitForPendingWrites.bind(connection);
  let arrive!: () => void;
  const arrived = new Promise<void>((resolve) => (arrive = resolve));
  vi.spyOn(connection, "waitForPendingWrites").mockImplementation(async (options) => {
    await arrived;
    return wait(options);
  });
  db.insert(app.notes, { text: "plain" });
  const closing = told(db.shutdown({ waitForSync: true }));
  await idle();
  expire();
  await idle();
  expect(closing).toEqual({});
  arrive();
  await vi.waitFor(() => expect(closing.how).toBe("done"));
  expect(warnings()).toEqual([]);
});

/** Contract: a write stored at the last moment gets the time its upload takes. */
it("uploads a write that is stored just before the 5 seconds end", async () => {
  const write = say("one");
  const uploaded = told(write.wait(GLOBAL));
  const closing = db.shutdown({ waitForSync: true });
  await idle();
  answer("made");
  await write.wait({ tier: "local" });
  expire();
  await closing;
  await vi.waitFor(() => expect(uploaded.how).toBe("done"));
  expect(warnings()).toEqual([]);
});

/**
 * Contract: an outage during the sign-out costs no write. Back online, each is
 * listed for a moment while its key is checked, which isn't a wait for a key.
 */
it("uploads what is stored once the connection is back", async () => {
  answer("made");
  const bob = await openEncryptedTestDevice(host, { app, permissions }, cleanups);
  await db.encryption.members.add(rooms, roomId, bob.account).wait(GLOBAL);
  await say("one").wait(GLOBAL);
  await db.disconnect();
  await say("two").wait({ tier: "local" });
  const closing = told(db.shutdown({ waitForSync: true }));
  await idle();
  expire(7_000);
  await idle();
  expect(closing).toEqual({});
  await db["connection"].reconnect();
  await vi.waitFor(() => expect(closing.how).toBe("done"), 10_000);
  await vi.waitFor(async () => expect(await texts(bob.db)).toEqual(["one", "two"]), 10_000);
  expect(warnings()).toEqual([]);
});

/** Bob, a member of a room whose key only Alice can make, and two messages he wrote there. */
async function withoutKey(dataPath?: string) {
  answer("made");
  const bob = await openEncryptedTestDevice(host, { app, permissions, dataPath }, cleanups);
  await db.encryption.members.add(rooms, roomId, bob.account).wait(GLOBAL);
  await vi.waitFor(async () => {
    expect(await bob.db.all(app.rooms, { tier: "remote" })).toHaveLength(1);
  }, 10_000);
  const his = ["one", "two"].map((text) => bob.db.insert(app.messages, { roomId, text }));
  expect(bob.db.getSyncStatus().pendingUploads).toBe(2);
  await Promise.all(his.map((write) => write.wait({ tier: "local" })));
  await vi.waitFor(async () => {
    expect(await bob.db.encryption.waitingWrites.list()).toHaveLength(2);
  }, 10_000);
  expect(bob.db.getSyncStatus().pendingUploads).toBe(2);
  return bob;
}
const texts = async (from: Db) =>
  (await from.all(app.messages, { tier: "remote" })).map(({ text }) => text).sort();
/** Runs the 5 seconds' end until `work` is done. */
const pastLimit = async (work: Promise<void>) => {
  const over = told(work);
  await vi.waitFor(() => {
    expire();
    expect(over.how).toBeDefined();
  }, 10_000);
  return work;
};

/**
 * Contract: stored writes that no key comes for hold no sign-out. They stay on
 * the device, out of sight of who signs in next, and go up once each when
 * their account is back and the key is there.
 *
 * ```text
 * Bob ──one, two──► device ──sign-out──► Carol ──► Bob again ◄──key── Alice
 * ```
 */
it("keeps stored writes without a key on the device over a sign-out", async () => {
  const bob = await withoutKey(`${await mkdtemp(`${tmpdir()}/e2ee-waiting-`)}/device`);
  await expect(bob.db.waitForSync({ timeoutMs: 20 })).rejects.toThrow(WriteWaitTimeoutError);
  const key = bob.session.exportDeviceKey();
  await pastLimit(bob.session.signOut());
  expect(warnings()).toEqual([expect.stringMatching(/2 write\(s\).*stay on this device/)]);

  await bob.session.createDeviceAccount();
  const carols = bob.session.db;
  expect(carols.getSyncStatus().pendingUploads).toBe(0);
  expect(await carols.all(app.messages, { tier: "local-first" })).toEqual([]);
  await carols.insert(app.notes, { text: "hers" }).wait(GLOBAL);
  await bob.session.signOut();
  expect(await texts(db)).toEqual([]);

  await bob.session.restoreDeviceAccount(key);
  await say("from Alice").wait(GLOBAL);
  await vi.waitFor(async () => {
    expect(await texts(db)).toEqual(["from Alice", "one", "two"]);
    expect(bob.session.db.getSyncStatus().pendingUploads).toBe(0);
  }, 20_000);
  expect(await texts(bob.session.db)).toEqual(["from Alice", "one", "two"]);
}, 60_000);

/** Contract: one that isn't stored either adds nothing to the 5 seconds, and is reported. */
it("ends a sign-out with stored and unstored writes that need a key", async () => {
  const bob = await withoutKey();
  const more = new Promise<void>(() => {});
  bob.db.currentRuntime()!.countUntilWritten!(more);
  await pastLimit(bob.session.signOut());
  expect(warnings()).toEqual([
    expect.stringMatching(/1 write\(s\).*weren't stored/),
    expect.stringMatching(/2 write\(s\).*They are lost/),
  ]);
}, 60_000);

/** Contract: another tab that goes on adding such writes doesn't hold the sign-out. */
it("ends a sign-out while another tab adds writes that need a key", async () => {
  const bob = await withoutKey();
  const { waitingWrites } = bob.db.encryption;
  const own = await waitingWrites.list();
  const added: typeof own = [];
  vi.spyOn(waitingWrites, "list").mockImplementation(async () => {
    expire(2_000);
    added.push({ ...own[0]!, id: `other-${added.length}` });
    return [...own, ...added];
  });
  vi.spyOn(bob.db["connection"], "storePendingUploads").mockImplementation(
    async () => own.length + added.length,
  );
  await bob.db.shutdown({ waitForSync: true });
  expect(added.length).toBeLessThan(6);
  expect(warnings()).toHaveLength(1);
}, 60_000);

/** Contract: `close()` has a limit of its own, and fails when writes are lost. */
it("fails the close of a client in memory that loses writes", async () => {
  const bob = await withoutKey();
  const closing = bob.session.close({ timeoutMs: 1_000 });
  await idle();
  expire();
  await expect(closing).rejects.toThrow(/closed with 2 writes the server never accepted/);
  expect(warnings()).toEqual([]);
}, 60_000);

/** Contract: a client that keeps nothing says that they are lost. */
it("says that stored writes without a key are lost with a client in memory", async () => {
  const bob = await withoutKey();
  await pastLimit(bob.session.signOut());
  expect(warnings()).toEqual([expect.stringMatching(/2 write\(s\).*They are lost/)]);
}, 60_000);

/**
 * Contract: beside them, an ordinary write still gets all the time it needs,
 * and the 5 seconds start only after it: a slow upload also holds up the check
 * of a key, and the row that waits for that check.
 */
it("waits for an ordinary write beside stored ones without a key", async () => {
  const bob = await withoutKey();
  const count = vi.spyOn(bob.db["connection"], "storePendingUploads").mockResolvedValue(3);
  const signingOut = told(bob.session.signOut());
  for (let turn = 0; turn < 5; turn++) {
    expire();
    await idle();
  }
  expect(signingOut).toEqual({});
  count.mockRestore();
  await idle();
  await idle();
  expect(signingOut).toEqual({});
  await vi.waitFor(() => {
    expire();
    expect(signingOut.how).toBe("done");
  }, 10_000);
  expect(warnings()).toEqual([expect.stringMatching(/2 write\(s\)/)]);
}, 60_000);
