import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { afterEach, beforeEach, expect, it } from "vitest";
import { deploy } from "../dev/catalogue.js";
import { startLocalJazzServer, type LocalJazzServerHandle } from "../dev/dev-server.js";
import type { Db } from "../runtime/db.js";
import { loadTestPermissions, testApp } from "../testing/test-app.js";
import { createJazzContext, type JazzContext } from "./create-jazz-context.js";
import { isUserConnectionLimitError, type UserConnectionOptions } from "./user-connections.js";

// The backend and each user it acts for have a connection of their own. A
// read still sees what any of them wrote before it, as on one connection:
//
//   alice.insert(row) ── held at the gate ──► server
//   bob.all()  ... waits until the server answered ... ──► server: row
//
// The gate holds what one connection sends for as long as a test needs.

const table = { columns: { title: "string" } } as const;
const app = testApp({ tables: { entries: table } });
const permissions = { tables: { entries: { read: "true", insert: "title != 'refused'" } } };
const secrets = { backendSecret: "backend-secret", adminSecret: "admin-secret" };
const GLOBAL = { tier: "global" } as const;
const LOCAL = { tier: "local-first" } as const;
/** Longer than any test may run: what ends was not ended by its time limit. */
const LONG = 600_000;

/** Passes connections on, holding what those in `held` send. */
async function startGate(serverUrl: string) {
  const { port, hostname } = new URL(serverUrl);
  const clients: Socket[] = [];
  let refusing = false;
  const server = createServer((client) => {
    if (refusing) return void client.destroy();
    clients.push(client);
    const target = connect(Number(port), hostname);
    client.pipe(target).pipe(client);
    for (const [socket, other] of [
      [client, target],
      [target, client],
    ] as const) {
      socket.on("error", () => other.destroy());
      socket.on("close", () => other.destroy());
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const down = () => {
    server.close();
    for (const client of clients) client.destroy();
  };
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    clients,
    /** `lost` close, and nothing opens in their place. */
    drop(lost: readonly Socket[]) {
      refusing = true;
      for (const client of lost) client.destroy();
    },
    /** The server goes away. */
    down,
  };
}

let server: LocalJazzServerHandle;
let gate: Awaited<ReturnType<typeof startGate>>;
let context: JazzContext;
let elsewhere: JazzContext;
let start: (userConnections?: UserConnectionOptions) => Promise<unknown>;

const user = (name: string) =>
  context.forSession({
    issuer: "https://issuer.example",
    user_id: name,
    account_id: `00000000-0000-4000-8000-${Buffer.from(name.padEnd(6)).toString("hex")}`,
    claims: {},
    authMode: "external",
  });
const titles = (rows: readonly { title: string }[]) => rows.map((row) => row.title).sort();
const read = async (db: Db) => titles(await db.all(app.entries));

/** Opens a client, and holds what it sends from here on, until the returned call. */
async function held(open: () => Db): Promise<[Db, () => void, readonly Socket[]]> {
  const before = gate.clients.length;
  const db = open();
  await db.all(app.entries);
  const opened = gate.clients.slice(before);
  // The backend's own is open already, and then the only one.
  const own = opened.length ? opened : [...gate.clients];
  expect(own.length).toBeGreaterThan(0);
  for (const client of own) client.pause();
  return [db, () => own.forEach((client) => client.resume()), own];
}

/** A live read of `db`, once it has its first rows. */
function following(db: Db): Promise<() => void> {
  return new Promise((resolve) => {
    const stop = db.subscribe(app.entries, () => resolve(() => stop()));
  });
}

/** Enough round trips on `db`'s connection for whatever does not wait to have ended. */
async function roundTrips() {
  const db = elsewhere.asBackend();
  for (let i = 0; i < 5; i++) await db.all(app.entries);
}

/** `work`, and whether it ended yet. */
function follow<T>(work: Promise<T>) {
  const state = { ended: false, work };
  const end = () => void (state.ended = true);
  work.then(end, end);
  return state;
}

beforeEach(async () => {
  server = await startLocalJazzServer(secrets);
  gate = await startGate(server.url);
  const { bundle } = await deploy({
    appId: server.appId,
    serverUrl: server.url,
    adminSecret: secrets.adminSecret,
    app,
    permissions: { format: 1, ...permissions } as never,
  });
  const open = (serverUrl: string, userConnections?: UserConnectionOptions) =>
    createJazzContext({
      appId: server.appId,
      app,
      permissions: loadTestPermissions(app as never, permissions as never).permissions,
      driver: { type: "memory" },
      serverUrl,
      backendSecret: secrets.backendSecret,
      bundle,
      env: "test",
      userConnections,
    });
  elsewhere = open(server.url);
  start = (userConnections) => {
    context = open(gate.url, userConnections);
    // Its own connection opens first, whoever's is asked for.
    return read(context.asBackend());
  };
});

afterEach(async () => {
  for (const client of gate.clients) client.resume();
  gate.down();
  await Promise.all([context.shutdown(), elsewhere.shutdown()]);
  await server.stop();
});

it.each([
  ["one user", "another user", () => user("alice"), () => user("bob")],
  ["the backend", "a user", () => context.asBackend(), () => user("bob")],
  ["a user", "the backend", () => user("alice"), () => context.asBackend()],
] as const)("what %s wrote before it is in the read of %s", async (_w, _r, writes, reads) => {
  await start();
  const [writer, release] = await held(writes);
  const reader = reads();
  writer.insert(app.entries, { title: "before" });
  const reading = follow(read(reader));
  await roundTrips();
  expect(reading.ended).toBe(false);
  release();
  expect(await reading.work).toEqual(["before"]);
});

it("so it is in a transaction's first read, and in a live read's first rows", async () => {
  await start();
  const bob = user("bob");
  await read(bob);
  const [alice, release] = await held(() => user("alice"));
  alice.insert(app.entries, { title: "before" });
  const inTransaction = bob.transaction(async (tx) => titles(await tx.all(app.entries)));
  const seen: string[][] = [];
  const stop = bob.subscribe(app.entries, (rows) => seen.push(titles(rows)));
  await roundTrips();
  release();
  expect(await (await inTransaction).wait(GLOBAL)).toEqual(["before"]);
  await expect.poll(() => seen.length).toBeGreaterThan(0);
  expect(seen[0]).toEqual(["before"]);
  stop();
});

it("a write the server refuses neither fails the read nor is reported by it", async () => {
  await start();
  const bob = user("bob");
  const [alice, release] = await held(() => user("alice"));
  const refused = alice.insert(app.entries, { title: "refused" });
  alice.insert(app.entries, { title: "after it" });
  const reading = read(bob);
  release();
  expect(await reading).toEqual(["after it"]);
  await expect(refused.wait(GLOBAL)).rejects.toMatchObject({ code: "permission_denied" });
});

it("a write made after the read started does not hold it up", async () => {
  await start();
  const bob = user("bob");
  await read(bob);
  const [alice, releaseAlice] = await held(() => user("alice"));
  const [carol, releaseCarol] = await held(() => user("carol"));
  alice.insert(app.entries, { title: "before" });
  const reading = read(bob);
  carol.insert(app.entries, { title: "after" });
  releaseAlice();
  expect(await reading).toEqual(["before"]);
  releaseCarol();
});

it("a `local-first` read waits no longer than its own limit", async () => {
  await start();
  const bob = user("bob");
  await read(bob);
  const [alice, release] = await held(() => user("alice"));
  alice.insert(app.entries, { title: "before" });
  const limited = (firstLoadRemoteWaitMs: number) =>
    bob.all(app.entries, { ...LOCAL, firstLoadRemoteWaitMs });
  expect(await limited(0)).toEqual([]);
  expect(await limited(1)).toEqual([]);
  release();
});

it("once the server is gone, reads end as they do without a write before them", async () => {
  await start();
  const bob = user("bob");
  await read(bob);
  const [alice] = await held(() => user("alice"));
  alice.insert(app.entries, { title: "before" });
  const local = bob.all(app.entries, { ...LOCAL, firstLoadRemoteWaitMs: LONG });
  const remote = read(bob);
  gate.down();
  expect(await local).toEqual([]);
  await expect(remote).rejects.toThrow();
  await expect(read(bob)).rejects.toThrow();
});

it("a write whose connection is lost no longer holds up other users", async () => {
  await start({ waitMs: LONG });
  const bob = user("bob");
  await read(bob);
  const [alice, , connections] = await held(() => user("alice"));
  alice.insert(app.entries, { title: "unsent" });
  const reading = follow(read(bob));
  await roundTrips();
  expect(reading.ended).toBe(false);
  gate.drop(connections);
  expect(await reading.work).toEqual([]);
  // Nor while its connection is still trying to come back.
  expect(await read(bob)).toEqual([]);
  expect(alice.getSyncStatus().pendingUploads).toBe(1);
});

it("a write that takes long holds up other users for `waitMs` at most", async () => {
  await start({ waitMs: 50 });
  const bob = user("bob");
  await read(bob);
  const [alice, release] = await held(() => user("alice"));
  alice.insert(app.entries, { title: "a long upload" });
  expect(await read(bob)).toEqual([]);
  release();
});

it("a write queued for a connection holds up no user who has one", async () => {
  await start({ max: 1, waitMs: LONG });
  const [alice, bob] = [user("alice"), user("bob")];
  const stop = await following(alice);
  bob.insert(app.entries, { title: "queued" });
  expect(await read(alice)).toEqual([]);
  stop();
});

it("one who needs a connection too fails at the limit, as without the write", async () => {
  await start({ max: 1, waitMs: 1 });
  const [alice, bob, carol] = [user("alice"), user("bob"), user("carol")];
  const stop = await following(alice);
  bob.insert(app.entries, { title: "queued" });
  const failed = await read(carol).catch((error: unknown) => error);
  expect(isUserConnectionLimitError(failed)).toBe(true);
  stop();
});
