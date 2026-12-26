import { createServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { exportJWK, generateKeyPair, SignJWT } from "jose";
import { afterEach, describe, expect, it, vi } from "vitest";
import { parseJwtPayload } from "../runtime/client-session.js";
import type { Db } from "../runtime/db.js";
import type { SyncStatus } from "../runtime/sync-status.js";
import { testApp, testPermissions } from "../testing/index.js";
import {
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  isUserConnectionLimitError,
  memory,
  trustWorkload,
  type HostedClientConfig,
} from "./index.js";
import { requestSessionOf, sessionOfRequest } from "./jazz-client-host.js";
import { deviceAccountSession, verifiedLocalFirstRequestProof } from "./request-auth.js";

// `forUser` reads and writes over a connection of that user's own, into a
// store of their own:
//
//   client.db ─────────────── backend's store ──┐
//   client.forUser(alice) ─── alice's store ────┼──► core
//   client.forUser(bob) ───── bob's store ──────┘
//
// Connections close `idleMs` after their last use, and at most `max` are open.

const app = testApp({
  tables: {
    projects: { columns: { name: "string" } },
    members: {
      columns: { user: "uuid", project: "uuid" },
      relations: { target: { rel: "projects", column: "project" } },
    },
    topics: { columns: { title: "string" } },
    notes: { columns: { title: "string", owner: "uuid", room: "string" } },
  },
});
const NOTE = "owner = session.user and room = session.claims.room";
const permissions = {
  format: 1,
  tables: {
    projects: { read: "exists members(project = this.id, user = session.user)" },
    members: { read: "user = session.user" },
    topics: { read: "session.claims.role = 'editor'" },
    notes: { read: NOTE, insert: NOTE, update: NOTE },
  },
};
const GLOBAL = { tier: "global" } as const;
/** Longer than any test may run: what ends was not ended by its time limit. */
const LONG = 600_000;

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

function authenticate(request: Request) {
  const userId = request.headers.get("x-test-user");
  const claims = JSON.parse(request.headers.get("x-test-claims") ?? "{}");
  return userId
    ? { userId, claims, expiresAt: Math.floor(Date.now() / 1000) + 3600 }
    : acceptDeviceAccounts(request);
}

async function listen(server: ReturnType<typeof createServer>): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(
    () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(resolve);
      }),
  );
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

type Options = Partial<Parameters<typeof createJazz>[0]>;

async function world(userConnections: HostedClientConfig["userConnections"], more: Options = {}) {
  const jazz = await createJazz({
    app,
    permissions,
    store: memory(),
    authenticate,
    ...more,
  } as Parameters<typeof createJazz>[0]).ready();
  cleanups.push(() => jazz.close());
  const admin = await jazz.createClient();
  const client = await jazz.createClient({ userConnections });
  const alice = await jazz.createAccountFor("alice");
  const bob = await jazz.createAccountFor("bob");
  const note = (owner: string, title: string, room = "a") => ({ owner, title, room });
  const as = (userId: string, room = "a") => client.forUser({ userId, claims: { room } });
  return { jazz, admin: admin.db, client, alice, bob, note, as };
}

function gate() {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => (open = resolve));
  return { open, opened };
}

const storeOf = (db: Db) => (db as any).coreSource.currentRuntime as object | undefined;
/** Until `db`'s connection and store closed while idle. */
const closed = (db: Db) =>
  expect.poll(() => storeOf(db), { timeout: 20_000, interval: 5 }).toBeUndefined();
const connected = (db: Db) =>
  (db as any).coreSource.parent.connections.has((db as any).coreSource) as boolean;

const titles = async (db: Db) =>
  (await db.all(app.notes, { tier: "remote" })).map((row) => row.title).sort();

/** Past this millisecond: sign-ins are told apart by it. */
async function tick() {
  const before = Date.now();
  await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(before);
}

/** A live read of `db`'s notes, and the titles it delivered last. */
function follow(db: Db, onError?: (error: Error) => void) {
  const seen: string[][] = [];
  const stop = db.subscribe(app.notes, {
    onUpdate: (rows) => seen.push(rows.map((row) => row.title).sort()),
    onError,
  });
  return { stop, last: () => seen.at(-1) };
}

describe("a user's own connection", () => {
  it("reads what the server lists for that user, as it changes", async () => {
    const { admin, client, alice } = await world({});
    const p = await admin.insert(app.projects, { name: "p" }).wait(GLOBAL);
    const q = await admin.insert(app.projects, { name: "q" }).wait(GLOBAL);
    const member = await admin.insert(app.members, { user: alice, project: p.id }).wait(GLOBAL);
    const db = await client.forUser({ userId: "alice" });
    const names = async () => (await db.all(app.projects)).map((row) => row.name);
    const live: string[][] = [];
    const stop = db.subscribe(app.projects, (rows) => live.push(rows.map((row) => row.name)));
    expect(await names()).toEqual(["p"]);
    await admin.update(app.members, member.id, { project: q.id }).wait(GLOBAL);
    expect(await names()).toEqual(["q"]);
    await expect.poll(() => live.at(-1)).toEqual(["q"]);
    stop();
  });

  it("is shared by calls with the same user and claims, and by no others", async () => {
    const { admin, client } = await world({});
    await admin.insert(app.topics, { title: "for editors" }).wait(GLOBAL);
    const user = (userId: string, claims: Record<string, unknown>) =>
      client.forUser({ userId, claims });
    const editor = await user("alice", { role: "editor", org: { a: 1, b: 2 } });
    const again = await user("alice", { org: { b: 2, a: 1 }, role: "editor" });
    const viewer = await user("alice", { role: "viewer" });
    const bob = await user("bob", { role: "viewer" });
    const rows = await Promise.all([editor, again, viewer, bob].map((db) => db.all(app.topics)));
    expect(rows.map((found) => found.length)).toEqual([1, 1, 0, 0]);
    expect(storeOf(again)).toBe(storeOf(editor));
    expect(new Set([editor, viewer, bob, client.db].map(storeOf)).size).toBe(4);
    // Each store holds only what the server served that user.
    const held = await Promise.all(
      [editor, viewer, bob].map((db) =>
        db.all(app.topics, { tier: "local-first", firstLoadRemoteWaitMs: 0 }),
      ),
    );
    expect(held.map((found) => found.length)).toEqual([1, 0, 0]);
  });

  it("acts for the user a request's session names", async () => {
    const { jazz, client, alice, note } = await world({});
    const headers = { "x-test-user": "alice", "x-test-claims": JSON.stringify({ room: "a" }) };
    const session = await jazz.sessionFor(new Request("http://app.example/api", { headers }));
    const db = await client.forUser(session!);
    await db.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    expect((await db.all(app.notes)).map((row) => row.title)).toEqual(["mine"]);
    expect(storeOf(db)).not.toBe(storeOf(client.db));
  });

  /** Asks `jazz` for the session of a device account of its own. */
  async function deviceOf(jazz: Awaited<ReturnType<typeof world>>["jazz"]) {
    const server = createServer((req, res) => jazz.nodeHandler(req, res));
    await jazz.attach(server);
    const origin = await listen(server);
    const device = await createJazzClient({
      app,
      permissions: testPermissions(app, permissions),
      serverUrl: `${origin}/jazz`,
      driver: { type: "memory" },
      initial: "device",
    });
    cleanups.push(() => device.close());
    await device.db.all(app.notes);
    return async () => {
      const headers = { authorization: `Bearer ${device.db.getDeviceAccountProof()}` };
      const request = new Request(`${origin}/api`, { headers });
      return (await jazz.sessionFor(request, { deviceAccounts: true }))!;
    };
  }

  type DeviceSession = Awaited<ReturnType<Awaited<ReturnType<typeof deviceOf>>>>;

  const proofOf = (session: DeviceSession, appId: string) => {
    const inner = sessionOfRequest(session, "test", appId);
    const proof = verifiedLocalFirstRequestProof(inner)!;
    return { inner, proof, claims: parseJwtPayload(proof.token) as { exp: number } };
  };
  const expiryOf = (session: DeviceSession, appId: string) => proofOf(session, appId).claims.exp;

  /** `session` with a proof that expires at `exp`. Only opening a store checks its signature. */
  function renewed(session: DeviceSession, appId: string, exp: number) {
    const { inner, proof, claims } = proofOf(session, appId);
    const payload = Buffer.from(JSON.stringify({ ...claims, exp })).toString("base64url");
    const [header, , signature] = proof.token.split(".");
    const newer = deviceAccountSession(
      {
        token: `${header}.${payload}.${signature}`,
        subject: inner.user_id,
        account: inner.account_id!,
      },
      proof.appId,
      proof.audience ?? proof.appId,
    );
    return requestSessionOf(proof.appId, newer);
  }

  it("a device account's live read goes on until the newest proof it was given expires", async () => {
    const { jazz, client } = await world({ idleMs: LONG });
    const session = await (await deviceOf(jazz))();
    const exp = expiryOf(session, jazz.appId);
    vi.useFakeTimers({ toFake: ["Date"], now: exp * 1000 - 300 });
    cleanups.push(async () => vi.useRealTimers());
    const db = await client.forUser(session);
    const errors: string[] = [];
    const [delivered, ended] = [gate(), gate()];
    db.subscribe(app.notes, {
      onUpdate: delivered.open,
      onError: (error) => {
        errors.push(error.message);
        ended.open();
      },
    });
    await delivered.opened;
    await client.forUser(renewed(session, jazz.appId, exp + 1));
    // The older one again takes nothing away.
    await client.forUser(session);
    vi.setSystemTime(exp * 1000);
    await expect(db.all(app.notes)).resolves.toEqual([]);
    vi.setSystemTime((exp + 1) * 1000);
    await ended.opened;
    expect(errors).toEqual([expect.stringMatching(`^token expired: exp=${exp + 1},`)]);
  });

  it("serves a device account until its proof expires, and again with a newer one", async () => {
    const { jazz, client } = await world({ idleMs: LONG });
    const session = await (await deviceOf(jazz))();
    const exp = expiryOf(session, jazz.appId);
    vi.useFakeTimers({ toFake: ["Date"], now: exp * 1000 - 1 });
    cleanups.push(async () => vi.useRealTimers());
    const db = await client.forUser(session);
    const errors: Error[] = [];
    // Not `expect.poll`, which moves the paused clock.
    const [delivered, ended] = [gate(), gate()];
    db.subscribe(app.notes, {
      onUpdate: delivered.open,
      onError: (error) => {
        errors.push(error);
        ended.open();
      },
    });
    await delivered.opened;
    await db.all(app.notes);
    expect(errors).toEqual([]);
    const store = storeOf(db);
    vi.setSystemTime(exp * 1000);
    const expired = /^token expired: /;
    await ended.opened;
    expect(errors).toEqual([expect.objectContaining({ message: expect.stringMatching(expired) })]);
    await expect((async () => db.all(app.notes))()).rejects.toThrow(expired);
    await expect((async () => db.all(app.notes, { tier: "local-first" }))()).rejects.toThrow(
      expired,
    );
    expect(() => db.insert(app.topics, { title: "late" })).toThrow(expired);
    await expect(
      (async () => db.transaction((tx) => void tx.insert(app.topics, { title: "late" })))(),
    ).rejects.toThrow(expired);
    // A newer proof goes on, over the store that is still open.
    const again = await client.forUser(renewed(session, jazz.appId, exp + 60));
    await expect(again.all(app.notes)).resolves.toEqual([]);
    expect(storeOf(again)).toBe(store);
  });

  it("serves a device account whose proof the backend checked, where the server refuses its key", async () => {
    const { jazz, client, note } = await world({}, { deviceAccounts: { classicalKeys: "refuse" } });
    const session = await (await deviceOf(jazz))();
    const db = await client.forUser(session);
    await expect(db.all(app.notes)).resolves.toEqual([]);
    await expect(
      db.insert(app.notes, note(session!.user!, "no such claim")).wait(GLOBAL),
    ).rejects.toMatchObject({ code: "permission_denied" });
  });

  it("ends with `revokeUser`, and a new `forUser` opens another", async () => {
    const { jazz, client, alice, bob, note, as } = await world({});
    const [db, other] = [await as("alice"), await as("bob")];
    await db.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    await other.insert(app.notes, note(bob, "bob's")).wait(GLOBAL);
    const bobs = storeOf(other);
    // `revokeUser` refuses sign-ins from before it, to the millisecond.
    const before = Date.now();
    await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(before);
    await jazz.revokeUser("alice");
    await expect(db.all(app.notes)).rejects.toThrow(/revokeUser/);
    const fresh = await as("alice");
    expect(storeOf(fresh)).not.toBe(storeOf(db));
    expect((await fresh.all(app.notes)).map((row) => row.title)).toEqual(["mine"]);
    expect(storeOf(other)).toBe(bobs);
    expect(await client.db.all(app.notes)).toHaveLength(2);
  });

  it("states the claims as JSON, and is shared by calls that state the same", async () => {
    const { client } = await world({});
    const store = async (more: Record<string, unknown>) =>
      storeOf(await client.forUser({ userId: "alice", claims: { room: "a", ...more } }));
    const [one, two] = [new Date(1), new Date(2)];
    const stated = [
      { until: one },
      { until: two },
      { until: [] },
      { until: {} },
      { until: [["a", 1]] },
      { until: { a: 1 } },
      { until: ["object", [["a", 1]]] },
      { until: "1" },
      { until: 1 },
      { until: null },
      {},
    ];
    const stores = [];
    for (const claims of stated) stores.push(await store(claims));
    expect(new Set(stores).size).toBe(stated.length);
    expect(await store({ until: one.toJSON() })).toBe(stores[0]);
    expect(await store({ until: undefined })).toBe(stores.at(-1));
    await expect(store({ until: 1n })).rejects.toThrow(/bigint/);
  });

  it("doesn't report a write as saved once it forgot what the server refused", async () => {
    const { bob, note, as } = await world({ idleMs: 1 });
    const db = await as("alice");
    const first = db.insert(app.notes, note(bob, "bob's"));
    await expect(first.wait(GLOBAL)).rejects.toMatchObject({ code: "permission_denied" });
    let last = first;
    for (let refused = 0; refused < 1_024; refused++)
      last = db.insert(app.notes, note(bob, "bob's"));
    await closed(db);
    await expect(first.wait(GLOBAL)).rejects.toThrow(/no longer known/);
    await expect(last.wait(GLOBAL)).rejects.toMatchObject({ code: "permission_denied" });
  });

  it("a session from `sessionFor` keeps the time it was established", async () => {
    const { jazz, client, alice, note, as } = await world({});
    const headers = { "x-test-user": "alice", "x-test-claims": '{"room":"a"}' };
    const request = () => new Request("http://app.example/api", { headers });
    const older = await jazz.sessionFor(request());
    const before = Date.now();
    await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(before);
    const db = await as("alice");
    await db.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    // Of its own, which it shares with calls that pass the same session.
    const own = [await client.forUser(older!), await client.forUser(older!)];
    expect(storeOf(own[0]!)).not.toBe(storeOf(db));
    expect(storeOf(own[1]!)).toBe(storeOf(own[0]!));
    await jazz.revokeUser("alice");
    const late = await client.forUser(older!);
    // Later calls don't share what it opened.
    const revoked = Date.now();
    await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(revoked);
    const fresh = await client.forUser((await jazz.sessionFor(request()))!);
    await fresh.insert(app.notes, note(alice, "more")).wait(GLOBAL);
    expect(await titles(fresh)).toEqual(["mine", "more"]);
    await expect(late.all(app.notes)).rejects.toThrow(/revokeUser/);
  });

  it("shares a connection only for the same login, account and permissions", async () => {
    const { client, alice, bob, as } = await world({ idleMs: LONG });
    const db = await as("alice");
    const { session } = (db as any).coreSource.owner;
    const root = (client.db as any).coreSource;
    const share = (change: object) =>
      root.forUser({ ...session, ...change }, Date.now()) === (db as any).coreSource;
    expect(share({})).toBe(true);
    expect(share({ account_id: bob })).toBe(false);
    expect(share({ user_id: "bob" })).toBe(false);
    expect(share({ issuer: "elsewhere" })).toBe(false);
    expect(share({ claims: { room: "b" } })).toBe(false);
    // The issuer decides what kind of login it is.
    expect(share({ authMode: "device-account" })).toBe(true);
    root.config.bundle = "another bundle";
    expect(share({ account_id: alice })).toBe(false);
  });

  it("keeps the store open for a call that just got it", async () => {
    const { as } = await world({ idleMs: LONG });
    const { coreSource } = (await as("alice")) as any;
    await expect.poll(() => coreSource.inUse()).toBe(false);
    coreSource.userClient();
    expect(coreSource.inUse()).toBe(true);
    await expect.poll(() => coreSource.inUse()).toBe(false);
  });

  it("goes on for a `forUser` made after `revokeUser`, whatever older handles did", async () => {
    const { jazz, alice, note, as } = await world({ idleMs: 1 });
    const older = await as("alice");
    await older.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    await closed(older);
    await tick();
    await jazz.revokeUser("alice");
    await tick();
    // The older handle's connection opens again, and is refused.
    const refused = older.all(app.notes).catch((error: unknown) => error);
    const fresh = await as("alice");
    await fresh.insert(app.notes, note(alice, "more")).wait(GLOBAL);
    expect(await titles(fresh)).toEqual(["mine", "more"]);
    expect(String(await refused)).toMatch(/revokeUser/);
  });

  it("a newer handle on a connection the server ended gets another", async () => {
    const { jazz, alice, note, as } = await world({});
    const [older, newer] = [await as("alice"), await as("alice")];
    expect(storeOf(newer)).toBe(storeOf(older));
    await older.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    await jazz.revokeUser("alice");
    // Signed in after it, on a connection that opened before.
    (newer as any).authenticatedAt = Date.now() + 1;
    expect(await titles(newer)).toEqual(["mine"]);
    await newer.insert(app.notes, note(alice, "more")).wait(GLOBAL);
    await expect(older.all(app.notes)).rejects.toThrow(/revokeUser/);
    expect(await titles(newer)).toEqual(["mine", "more"]);
  });

  it("a `forUser` after `revokeUser` opens a connection of its own, also while offline", async () => {
    const { jazz, client, as } = await world({ idleMs: LONG });
    const older = await as("alice");
    await older.all(app.notes);
    // The server can't tell the older handle's connection.
    await client.db.disconnect();
    await tick();
    await jazz.revokeUser("alice");
    await tick();
    expect(storeOf(await as("alice"))).not.toBe(storeOf(older));
  });

  it("a newer handle's read that ends with the older session is made again", async () => {
    const { jazz, alice, note, as } = await world({});
    const db = await as("alice");
    await db.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    // As if signed in after the revocation below.
    (db as any).authenticatedAt = Date.now() + 60_000;
    const { coreSource } = db as any;
    const cut = vi
      .spyOn(coreSource.userClient(), "queryInternal")
      .mockImplementationOnce(async () => {
        await jazz.revokeUser("alice");
        await expect.poll(() => coreSource.refusal).toBeDefined();
        throw coreSource.refusal;
      });
    expect(await titles(db)).toEqual(["mine"]);
    expect(cut).toHaveBeenCalledOnce();
    expect((db as any).coreSource).not.toBe(coreSource);
  });

  it("a newer handle's `onMutationError` goes on with its next connection", async () => {
    const { jazz, alice, note, as } = await world({});
    const db = await as("alice");
    await db.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    (db as any).authenticatedAt = Date.now() + 60_000;
    const refused: string[] = [];
    db.onMutationError((event) => refused.push(event.transaction.transactionId));
    const { coreSource } = db as any;
    await jazz.revokeUser("alice");
    await expect.poll(() => coreSource.refusal).toBeDefined();
    const write = db.insert(app.notes, note(alice, "no such room", "b"));
    await expect.poll(() => refused).toEqual([await write.txId]);
    expect((db as any).coreSource).not.toBe(coreSource);
  });

  it("a handle shares no connection of a later sign-in", async () => {
    const { jazz, alice, note, as } = await world({});
    const [first, second] = [await as("alice"), await as("alice")];
    const now = Date.now();
    // Both share the first's connection, which states the first's time.
    (second as any).authenticatedAt = now + 1;
    await first.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(now + 1);
    await jazz.revokeUser("alice");
    const revoked = Date.now();
    await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(revoked);
    const fresh = await as("alice");
    expect(await titles(fresh)).toEqual(["mine"]);
    await expect(second.all(app.notes)).rejects.toThrow(/revokeUser/);
    await expect(second.insert(app.notes, note(alice, "late")).wait(GLOBAL)).rejects.toThrow(
      /revokeUser/,
    );
    await expect(first.all(app.notes)).rejects.toThrow(/revokeUser/);
    expect(await titles(fresh)).toEqual(["mine"]);
  });

  it("a live read ends with the session, and goes on for a newer handle", async () => {
    const { jazz, admin, alice, note, as } = await world({});
    const [older, newer] = [await as("alice"), await as("alice")];
    await older.insert(app.notes, note(alice, "one")).wait(GLOBAL);
    // As if signed in after the revocation below.
    (newer as any).authenticatedAt = Date.now() + 60_000;
    const errors: string[] = [];
    const ended = follow(older, (error) => errors.push(error.message));
    const live = follow(newer, (error) => errors.push(`newer: ${error.message}`));
    await expect.poll(live.last).toEqual(["one"]);
    await jazz.revokeUser("alice");
    await expect.poll(() => errors).toEqual([expect.stringMatching(/revokeUser/)]);
    await admin.insert(app.notes, note(alice, "two")).wait(GLOBAL);
    await expect.poll(live.last).toEqual(["one", "two"]);
    expect(ended.last()).toEqual(["one"]);
    live.stop();
  });

  it("closes once the server ended the session, and says which writes were lost", async () => {
    const { jazz, client, alice, note, as } = await world({ idleMs: LONG, max: 1 });
    const db = await as("alice");
    const saved = db.insert(app.notes, note(alice, "saved"));
    await saved.wait(GLOBAL);
    const before = Date.now();
    await expect.poll(() => Date.now(), { interval: 1 }).toBeGreaterThan(before);
    await jazz.revokeUser("alice");
    const lost: string[] = [];
    db.onMutationError((event) => lost.push(event.transaction.transactionId));
    const reported = db.insert(app.notes, note(alice, "reported"));
    await expect(reported.wait(GLOBAL)).rejects.toThrow(/revokeUser/);
    const unreported = db.insert(app.notes, note(alice, "unreported"));
    // The only place goes to the next user, though the writes got no answer.
    expect(await titles(await as("bob"))).toEqual([]);
    await closed(db);
    await expect.poll(() => lost).toEqual([await unreported.txId]);
    await saved.wait(GLOBAL);
    await expect(reported.wait(GLOBAL)).rejects.toThrow(/revokeUser/);
    await expect(unreported.wait(GLOBAL)).rejects.toThrow(/revokeUser/);
    expect(client.db.getSyncStatus()).toMatchObject({ pendingUploads: 0 });
  });

  it("advises on a row the user hasn't read", async () => {
    const { admin, alice, bob, note, as } = await world({});
    const { id } = await admin.insert(app.notes, note(alice, "mine")).wait(GLOBAL);
    const missing = crypto.randomUUID();
    const change = { title: "changed" };
    expect(await (await as("alice")).canUpdate(app.notes, id, change)).toBe("allowed");
    expect(await (await as("alice", "b")).canUpdate(app.notes, id, change)).toBe("denied");
    const db = await as("bob");
    expect(bob).not.toBe(alice);
    for (const row of [id, missing]) {
      expect(await db.canUpdate(app.notes, row, change)).toBe("denied");
      expect(await db.canDelete(app.notes, row)).toBe("denied");
    }
  });

  it("keeps a user's transaction apart from backend work inside it", async () => {
    const { admin, client, alice, note, as } = await world({});
    const db = await as("alice");
    const failed = db.transaction(async (tx) => {
      await tx.all(app.notes);
      tx.insert(app.notes, note(alice, "rolled back"));
      // The backend's own work commits by itself.
      await client.db.insert(app.notes, note(alice, "by the backend")).wait(GLOBAL);
      throw new Error("no");
    });
    await expect(failed).rejects.toThrow("no");
    expect((await admin.all(app.notes)).map((row) => row.title)).toEqual(["by the backend"]);
    const committed = await db.transaction(async (tx) => {
      const found = await tx.all(app.notes);
      tx.insert(app.notes, note(alice, `after ${found.length}`));
    });
    await committed.wait(GLOBAL);
    expect((await db.all(app.notes)).map((row) => row.title).sort()).toEqual([
      "after 1",
      "by the backend",
    ]);
  });
});

describe("a connection that closed while idle", () => {
  it("opens again on the next use, with what the server lists then", async () => {
    const { admin, alice, note, as } = await world({ idleMs: 1 });
    const db = await as("alice");
    await db.insert(app.notes, note(alice, "one")).wait(GLOBAL);
    await closed(db);
    await admin.insert(app.notes, note(alice, "two")).wait(GLOBAL);
    expect((await db.all(app.notes)).map((row) => row.title).sort()).toEqual(["one", "two"]);
  });

  it("still answers for the writes made on it", async () => {
    const { bob, alice, note, as } = await world({ idleMs: 1 });
    const db = await as("alice");
    const refusedEvents: string[] = [];
    db.onMutationError((event) => refusedEvents.push(event.code));
    const accepted = db.insert(app.notes, note(alice, "mine"));
    const refused = db.insert(app.notes, note(bob, "not mine"));
    await closed(db);
    await expect(accepted.wait(GLOBAL)).resolves.toMatchObject({ title: "mine" });
    await expect(refused.wait(GLOBAL)).rejects.toMatchObject({ code: "permission_denied" });
    expect(refusedEvents).toEqual(["permission_denied"]);
  });

  it("stays open while a streamed write takes in its source", async () => {
    const { admin, alice, note, as } = await world({ idleMs: 1 });
    const [db, other] = [await as("alice"), await as("bob")];
    const { owner, room } = note(alice, "");
    const rest = gate();
    const written = db.insertStreaming(app.notes, {
      owner,
      room,
      title: (async function* () {
        yield "first, ";
        await rest.opened;
        yield "last";
      })(),
    });
    const store = storeOf(db);
    // Another user's, opened later, has closed for being idle.
    await other.all(app.notes);
    await closed(other);
    expect(storeOf(db)).toBe(store);
    rest.open();
    await (await written).wait(GLOBAL);
    expect((await admin.all(app.notes)).map((row) => row.title)).toEqual(["first, last"]);
  });

  it("never reports a write that ended after it closed as saved", async () => {
    const { admin, alice, note, as } = await world({});
    const db = await as("alice");
    const { owner, room } = note(alice, "");
    const [reading, rest] = [gate(), gate()];
    const written = db.insertStreaming(app.notes, {
      owner,
      room,
      title: (async function* () {
        yield "first, ";
        reading.open();
        await rest.opened;
        yield "last";
      })(),
    });
    await reading.opened;
    const closing = (db as any).coreSource.close();
    rest.open();
    await expect(written.then((write) => write.wait(GLOBAL))).rejects.toThrow();
    await closing;
    expect(await admin.all(app.notes)).toEqual([]);
  });

  it("stays open while a live read or a transaction uses it", async () => {
    const { admin, alice, note, as } = await world({ idleMs: 1 });
    const [reads, writes, idle] = [await as("alice"), await as("alice", "b"), await as("bob")];
    const live = follow(reads);
    let finish!: () => void;
    const held = new Promise<void>((resolve) => (finish = resolve));
    let begun!: () => void;
    const started = new Promise<void>((resolve) => (begun = resolve));
    const transaction = writes.transaction(async (tx) => {
      await tx.all(app.notes);
      begun();
      await held;
      tx.insert(app.notes, note(alice, "in it", "b"));
    });
    await started;
    const stores = [reads, writes].map(storeOf);
    await idle.all(app.notes);
    await closed(idle);
    expect([reads, writes].map(storeOf)).toEqual(stores);
    await admin.insert(app.notes, note(alice, "news")).wait(GLOBAL);
    await expect.poll(live.last).toEqual(["news"]);
    finish();
    await (await transaction).wait(GLOBAL);
    live.stop();
    await closed(reads);
    await closed(writes);
    expect((await admin.all(app.notes)).map((row) => row.title).sort()).toEqual(["in it", "news"]);
  });

  it("stays open for the other handles when one shuts down, and closes with the last", async () => {
    const { admin, alice, note, as } = await world({ idleMs: LONG });
    const [one, two] = [await as("alice"), await as("alice")];
    const [ending, staying] = [follow(one), follow(two)];
    const open = one.beginTransaction();
    open.insert(app.notes, note(alice, "never committed"));
    await two.insert(app.notes, note(alice, "first")).wait(GLOBAL);
    await expect.poll(() => [ending.last(), staying.last()]).toEqual([["first"], ["first"]]);
    const store = storeOf(two);

    await one.shutdown();
    expect(() => one.insert(app.notes, note(alice, "too late"))).toThrow();
    await two.insert(app.notes, note(alice, "second")).wait(GLOBAL);
    await expect.poll(() => staying.last()).toEqual(["first", "second"]);
    expect(ending.last()).toEqual(["first"]);
    expect(storeOf(two)).toBe(store);
    expect(await titles(admin)).toEqual(["first", "second"]);

    staying.stop();
    await two.shutdown();
    await closed(two);
    // The next `forUser` opens another.
    const three = await as("alice");
    expect(await titles(three)).toEqual(["first", "second"]);
  });

  it("uploads what a handle wrote before it shut down, then closes", async () => {
    const { admin, client, alice, note, as } = await world({ idleMs: LONG });
    const db = await as("alice");
    await client.db.disconnect();
    db.insert(app.notes, note(alice, "unsent"));
    await db.shutdown();
    expect(client.db.getSyncStatus().pendingUploads).toBe(1);
    await client.db.reconnect();
    await closed(db);
    expect(await titles(admin)).toEqual(["unsent"]);
    expect(client.db.getSyncStatus().pendingUploads).toBe(0);
  });

  it("one handle's graceful shutdown leaves the others working meanwhile", async () => {
    const { client, alice, note, as } = await world({ idleMs: LONG });
    const [one, two] = [await as("alice"), await as("alice")];
    await client.db.disconnect();
    one.insert(app.notes, note(alice, "before"));
    const ending = one.shutdown({ waitForSync: true });
    const during = two.insert(app.notes, note(alice, "during"));
    await client.db.reconnect();
    await ending;
    await during.wait(GLOBAL);
    expect(await titles(two)).toEqual(["before", "during"]);
  });

  it("the backend's status counts its users' unsent writes, and what the server refused", async () => {
    const { client, alice, note, as } = await world({ idleMs: 50 });
    const db = await as("alice");
    const seen: SyncStatus[] = [];
    const stop = client.db.onSyncStatusChange((status) => seen.push(status));
    await client.db.disconnect();
    client.db.insert(app.projects, { name: "the backend's" });
    db.insert(app.notes, note(alice, "alice's"));
    const refused = db.insert(app.notes, note(alice, "wrong room", "b"));
    refused.wait(GLOBAL).catch(() => {});
    expect(client.db.getSyncStatus().pendingUploads).toBe(3);
    expect(db.getSyncStatus().pendingUploads).toBe(2);
    await expect.poll(() => seen.at(-1)?.pendingUploads).toBe(3);
    await client.db.reconnect();
    await closed(db);
    // Also once the user's store is gone.
    await expect
      .poll(() => seen.at(-1))
      .toMatchObject({ pendingUploads: 0, rejected: 1, synced: true });
    expect(db.getSyncStatus()).toMatchObject({ pendingUploads: 0, rejected: 1, synced: true });
    stop();
  });

  it("closes with the client, which waits for a store already closing", async () => {
    const { client, as } = await world({ idleMs: 1 });
    const db = await as("alice");
    const user = (db as any).coreSource.userClient();
    const [closing, held] = [gate(), gate()];
    const order: string[] = [];
    const retire = user.retire.bind(user);
    vi.spyOn(user, "retire").mockImplementation(async (...args: unknown[]) => {
      closing.open();
      await held.opened;
      await retire(...args);
      order.push("alice's store");
    });
    await closing.opened;
    const shutdown = client.close().then(() => order.push("the client"));
    setTimeout(held.open, 50);
    await shutdown;
    expect(order).toEqual(["alice's store", "the client"]);
  });

  it("closes with the client, also when an older handle opened it beside a newer one's", async () => {
    const { client, as } = await world({ idleMs: 1 });
    const older = await as("alice");
    await closed(older);
    const newer = await as("alice");
    const live = [follow(newer), follow(older)];
    await expect.poll(() => live.map(({ last }) => last())).toEqual([[], []]);
    expect(storeOf(older)).not.toBe(storeOf(newer));
    await client.close();
    expect([older, newer].map(storeOf)).toEqual([undefined, undefined]);
  });
});

describe("at the connection limit", () => {
  it("a read waits, and is answered once a connection comes free", async () => {
    const { admin, bob, note, as } = await world({ max: 1, waitMs: LONG });
    await admin.insert(app.notes, note(bob, "bob's")).wait(GLOBAL);
    const alice = await as("alice");
    const live = follow(alice);
    await expect.poll(live.last).toEqual([]);
    const other = await as("bob");
    const read = other.all(app.notes);
    expect(connected(other)).toBe(false);
    live.stop();
    expect((await read).map((row) => row.title)).toEqual(["bob's"]);
    expect([connected(alice), connected(other)]).toEqual([false, true]);
  });

  it("a read fails after `waitMs`, saying which limit and which setting", async () => {
    const { as } = await world({ max: 2, maxPerUser: 1, waitMs: 1 });
    const live = [follow(await as("alice")), follow(await as("bob"))];
    await expect.poll(() => live.map(({ last }) => last())).toEqual([[], []]);
    const own = await (await as("alice", "b")).all(app.notes).catch((error: unknown) => error);
    expect(isUserConnectionLimitError(own)).toBe(true);
    expect(own).toMatchObject({
      code: "user_connection_limit",
      limit: "per-user",
      max: 1,
      setting: "userConnections.maxPerUser",
    });
  });

  it("a streamed write keeps its place while it takes in its source", async () => {
    const { admin, alice, note, as } = await world({ max: 1, waitMs: 1 });
    const [db, other] = [await as("alice"), await as("bob")];
    const [reading, rest] = [gate(), gate()];
    const written = db.insertStreaming(app.notes, {
      ...note(alice, ""),
      title: (async function* () {
        reading.open();
        await rest.opened;
        yield "streamed";
      })(),
    });
    await reading.opened;
    expect((db as any).coreSource.carries()).toBe("writes");
    await expect(other.all(app.notes, { tier: "remote" })).rejects.toSatisfy(
      isUserConnectionLimitError,
    );
    rest.open();
    await (await written).wait(GLOBAL);
    expect((await admin.all(app.notes)).map((row) => row.title)).toEqual(["streamed"]);
  });

  it("a live read's `onError` gets the failure", async () => {
    const { jazz, as } = await world({ max: 1, waitMs: 1 });
    await jazz.createAccountFor("carol");
    const live = follow(await as("alice"));
    await expect.poll(live.last).toEqual([]);
    const errors: Error[] = [];
    follow(await as("carol"), (error) => errors.push(error));
    await expect.poll(() => errors.length).toBe(1);
    expect(errors[0]).toMatchObject({
      code: "user_connection_limit",
      limit: "total",
      max: 1,
      setting: "userConnections.max",
    });
  });

  it("a write stays queued, and uploads once a connection comes free", async () => {
    const { admin, bob, note, as } = await world({ max: 1, waitMs: 1 });
    const live = follow(await as("alice"));
    await expect.poll(live.last).toEqual([]);
    const other = await as("bob");
    const write = other.insert(app.notes, note(bob, "queued"));
    await expect(write.wait({ ...GLOBAL, timeoutMs: 50 })).rejects.toMatchObject({
      code: "timeout",
    });
    expect(await admin.all(app.notes)).toEqual([]);
    live.stop();
    await write.wait(GLOBAL);
    expect((await admin.all(app.notes)).map((row) => row.title)).toEqual(["queued"]);
  });

  it("`close()` uploads queued writes first, past live reads", async () => {
    const { admin, client, bob, note, as } = await world({ max: 1, waitMs: LONG });
    const live = follow(await as("alice"));
    await expect.poll(live.last).toEqual([]);
    (await as("bob")).insert(app.notes, note(bob, "queued"));
    await client.close();
    expect((await admin.all(app.notes)).map((row) => row.title)).toEqual(["queued"]);
  });
});

it("says a user's unsent write is lost on `close()`, also with a persistent driver", async () => {
  const { jazz, admin, bob, note } = await world({});
  const directory = await mkdtemp(join(tmpdir(), "jazz-user-connections-"));
  cleanups.push(() => rm(directory, { recursive: true, force: true }));
  const client = await jazz.createClient({
    driver: { type: "persistent", dataPath: join(directory, "client.db") },
    userConnections: { max: 1 },
  });
  const live = follow(await client.forUser({ userId: "alice", claims: { room: "a" } }));
  await expect.poll(live.last).toEqual([]);
  const other = await client.forUser({ userId: "bob", claims: { room: "a" } });
  other.insert(app.notes, note(bob, "queued"));
  const lines: string[] = [];
  const warn = vi.spyOn(console, "warn").mockImplementation((line) => void lines.push(line));
  await client.close({ timeoutMs: 0 }).finally(() => warn.mockRestore());
  expect(lines).toEqual([
    expect.stringMatching(/closed with 1 write the server never accepted, which are lost/),
  ]);
  expect(await admin.all(app.notes)).toEqual([]);
});

/** Sessions of one account that differ only in their claims, one of them its own client. */
it("each session of a user reads back all it wrote, whatever their other sessions write", async () => {
  const { publicKey, privateKey } = await generateKeyPair("ES256");
  const jwk = { ...(await exportJWK(publicKey)), kid: "k1", alg: "ES256", use: "sig" };
  const issuer = await listen(
    createServer((request, response) => {
      response.setHeader("content-type", "application/json");
      response.end(
        JSON.stringify(
          request.url === "/jwks" ? { keys: [jwk] } : { issuer, jwks_uri: `${issuer}/jwks` },
        ),
      );
    }),
  );
  const audience = "https://app.example.test";
  const { jazz, alice, note, as } = await world(
    {},
    {
      backendClients: [
        trustWorkload({
          issuer,
          audience,
          claims: { sub: "tab" },
          as: () => ({ userId: "alice", claims: { room: "tab" } }),
        }),
      ],
    },
  );
  const server = createServer((req, res) => jazz.nodeHandler(req, res));
  await jazz.attach(server);
  const tab = await createJazzClient({
    app,
    permissions: testPermissions(app, permissions),
    serverUrl: `${await listen(server)}/jazz`,
    driver: { type: "memory" },
    credential: () =>
      new SignJWT({ sub: "tab" })
        .setProtectedHeader({ alg: "ES256", kid: "k1" })
        .setIssuer(issuer)
        .setAudience(audience)
        .setIssuedAt()
        .setExpirationTime("10m")
        .sign(privateKey),
  });
  cleanups.push(() => tab.close());
  const sessions = [
    { room: "a", db: await as("alice", "a") },
    { room: "b", db: await as("alice", "b") },
    { room: "tab", db: tab.db },
  ];
  const lives = sessions.map(({ db }) => follow(db));
  await expect.poll(() => lives.map(({ last }) => last())).toEqual([[], [], []]);
  const wrote: string[][] = sessions.map(() => []);
  for (let round = 0; round < 4; round++) {
    await Promise.all(
      sessions.map(({ room, db }, index) => {
        const title = `${room} ${round}`;
        wrote[index]!.push(title);
        return db.insert(app.notes, note(alice, title, room)).wait(GLOBAL);
      }),
    );
    const read = await Promise.all(sessions.map(({ db }) => db.all(app.notes)));
    expect(read.map((rows) => rows.map((row) => row.title).sort())).toEqual(wrote);
  }
  await expect.poll(() => lives.map(({ last }) => last())).toEqual(wrote);
  for (const { stop } of lives) stop();
});
