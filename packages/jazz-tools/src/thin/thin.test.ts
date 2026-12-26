import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { createDb as createLocalFirstDb } from "../runtime/default-create-db.js";
import type { Db } from "../runtime/db.js";
import { formatAuthSecret } from "../runtime/auth-secret-codec.js";
import { localAccountConfig } from "../runtime/testing/account-fixtures.js";
import { startTestJazz, testApp, type TestJazz } from "../testing/index.js";
import {
  createAccountManagerWithMinter,
  type AccountManagerConfig,
} from "../accounts/account-manager-core.js";
import {
  createClient,
  mintLocalFirstTokenInJs,
  prefetchThinQueries,
  upgradeToLocalFirst,
} from "./index.js";
import {
  THIN_WRITE_RESEND_WINDOW_MS,
  ThinConnectionLostError,
  ThinRuntime,
  ThinTransactionLostError,
} from "./thin-runtime.js";
import { killedServerApp } from "./fixtures/killed-server-app.js";

/** The account manager the thin entry used to export: it signs in JavaScript. */
const createAccountManager = (config: AccountManagerConfig) =>
  createAccountManagerWithMinter(config, mintLocalFirstTokenInJs);
import { decodeThinResponse, isThinResponse } from "./wire.js";
import { WebSocketCarrier } from "../runtime/native-runtime/websocket.js";
import { holdConnections, thinConnection } from "../runtime/testing/hold-connections.js";
import { PostcardReader } from "../runtime/native-runtime/native-codec.js";
import { JazzClient } from "../runtime/client.js";
import type { Session } from "../runtime/context.js";
import { LOCAL_FIRST_ISSUER, mintSelfSignedToken } from "./self-signed-token.js";
import { parseSnapshotRef, serializeSnapshotRef } from "../runtime/snapshot-ref.js";
// documents (branched by `branch`), files and notes; typed, for the streaming inputs.
import { app } from "../../tests/typed-app/apps/thin/jazz.generated.js";

const mine = "$createdBy = session.user";
const permissions = {
  format: 1,
  tables: {
    notes: { read: mine, insert: "true", update: mine, delete: mine },
    documents: { read: mine, insert: "true", update: mine },
    files: { read: mine, insert: "true" },
  },
};

const opened: Db[] = [];
let server: TestJazz | undefined;

afterEach(async () => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  for (const db of opened.splice(0)) await db.shutdown();
  await server?.stop();
  server = undefined;
});

async function startServer(
  coreOptions: { maxConnectionsPerUser?: number } = {},
): Promise<TestJazz> {
  server = await startTestJazz({
    app: app,
    permissions: permissions,
    coreOptions: { inMemory: true, ...coreOptions },
  });
  return server;
}

async function thinDb(server: Pick<TestJazz, "appId" | "url">, secret?: string): Promise<Db> {
  let stored: string | null = null;
  const accounts = await createAccountManager({
    appId: server.appId,
    serverUrl: server.url,
    store: {
      async read() {
        return stored;
      },
      async update(transform) {
        stored = transform(stored);
      },
    },
  });
  const db = await createClient({
    appId: server.appId,
    serverUrl: server.url,
    account: secret ? accounts.restoreLocalFirst(secret) : accounts.createLocalFirst(),
  });
  opened.push(db);
  return db;
}

describe("self-signed tokens", () => {
  it("are the tokens the native binding mints for the same seed", async () => {
    const { mintLocalFirstToken } = await import("jazz-napi");
    const seed = Buffer.alloc(32, 7).toString("base64url");
    for (const audience of ["my-app", "01234567-89ab-cdef-0123-456789abcdef"]) {
      for (let attempt = 0; ; attempt++) {
        const native = mintLocalFirstToken(seed, audience, 3600);
        const thin = mintSelfSignedToken(LOCAL_FIRST_ISSUER, {
          secret: seed,
          audience,
          ttlSeconds: 3600,
          nowSeconds: BigInt(Math.floor(Date.now() / 1000)),
        });
        // The two clocks may straddle a second.
        if (native !== thin && attempt < 3) continue;
        expect(thin).toBe(native);
        break;
      }
    }
  });
});

describe("thin client", () => {
  it("signs in on the next load with the token the last one minted, without signing again", async () => {
    const server = await startServer();
    let stored: string | null = null;
    const store = {
      async read() {
        return stored;
      },
      async update(transform: (current: string | null) => string) {
        stored = transform(stored);
      },
    };
    const open = async () => {
      const mintToken = vi.fn(mintLocalFirstTokenInJs);
      const accounts = await createAccountManagerWithMinter(
        { appId: server.appId, serverUrl: server.url, store },
        mintToken,
      );
      const db = await createClient({
        appId: server.appId,
        serverUrl: server.url,
        account: accounts.getLoggedIn() ?? accounts.createLocalFirst(),
      });
      opened.push(db);
      return { db, mintToken };
    };
    const first = await open();
    const note = first.db.insert(app.notes, { text: "first load", done: false });
    await note.wait({ tier: "global" });
    expect(first.mintToken).toHaveBeenCalledOnce();
    await expect.poll(() => JSON.parse(stored!).tokens).toBeDefined();
    await first.db.shutdown();

    // The reload: the server takes the stored token and names the same user.
    const second = await open();
    expect((await second.db.all(app.notes)).map((row) => row.text)).toEqual(["first load"]);
    await second.db
      .insert(app.notes, { text: "second load", done: false })
      .wait({ tier: "global" });
    expect(second.mintToken).not.toHaveBeenCalled();
  }, 60_000);

  it("reads, writes and subscribes through the server under its own policies", async () => {
    const server = await startServer();
    const alice = await thinDb(server);
    const deliveries: string[][] = [];
    const unsubscribe = alice.subscribe(app.notes, (rows) =>
      deliveries.push(rows.map((row) => row.text).sort()),
    );
    await expect.poll(() => deliveries.length, { timeout: 10_000 }).toBeGreaterThan(0);
    expect(deliveries.at(-1)).toEqual([]);

    const written = alice.insert(app.notes, { text: "from thin", done: false });
    expect(written.value).toMatchObject({ text: "from thin", done: false });
    await written.wait({ tier: "global" });
    await expect.poll(() => deliveries.at(-1), { timeout: 10_000 }).toEqual(["from thin"]);
    expect((await alice.all(app.notes)).map((row) => row.text)).toEqual(["from thin"]);

    await alice.update(app.notes, written.value.id, { done: true }).wait({ tier: "global" });
    expect(await alice.one(app.notes.where({ id: written.value.id }))).toMatchObject({
      done: true,
    });

    // Another user sees nothing of it, through the same server-side policies.
    const bob = await thinDb(server);
    expect(await bob.all(app.notes)).toEqual([]);

    await alice.delete(app.notes, written.value.id).wait({ tier: "global" });
    await expect.poll(() => deliveries.at(-1), { timeout: 10_000 }).toEqual([]);
    unsubscribe();
  }, 60_000);

  it("writes and reads values over a wire frame, and refuses writes past the most one takes", async () => {
    const server = await startServer();
    const alice = await thinDb(server);
    const deliveries: number[][] = [];
    const unsubscribe = alice.subscribe(app.notes, (rows) =>
      deliveries.push(rows.map((row) => row.text.length)),
    );
    await expect.poll(() => deliveries.length, { timeout: 10_000 }).toBeGreaterThan(0);
    // A 3 MB value goes out in parts, and comes back in parts, both as a
    // query's answer and as a live query's update.
    const long = "t".repeat(3 * 1024 * 1024);
    const written = alice.insert(app.notes, { text: long, done: false });
    await written.wait({ tier: "global" });
    expect((await alice.all(app.notes)).map((row) => row.text)).toEqual([long]);
    await expect.poll(() => deliveries.at(-1), { timeout: 10_000 }).toEqual([long.length]);
    // Past the most one request takes, refused here, and its wait settles.
    const huge = alice.insert(app.notes, { text: "h".repeat(33 * 1024 * 1024), done: false });
    await expect(huge.wait({ tier: "global" })).rejects.toThrow("sends in one request");
    // The connection goes on.
    await alice.update(app.notes, written.value.id, { done: true }).wait({ tier: "global" });
    unsubscribe();
  }, 120_000);

  it("shares data with a local-first client of the same account", async () => {
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(9));
    const replica = await createLocalFirstDb(
      await localAccountConfig(server.appId, server.url, secret),
    );
    opened.push(replica);
    await replica.insert(app.notes, { text: "from the replica", done: false }).wait({
      tier: "global",
    });

    const thin = await thinDb(server, secret);
    expect((await thin.all(app.notes)).map((row) => row.text)).toEqual(["from the replica"]);
    await thin.insert(app.notes, { text: "from thin", done: false }).wait({ tier: "global" });
    await expect
      .poll(
        async () =>
          (await replica.all(app.notes, { tier: "remote" })).map((row) => row.text).sort(),
        { timeout: 10_000 },
      )
      .toEqual(["from the replica", "from thin"]);
  }, 60_000);

  it("reads the server as of a past time, thin and local-first alike", async () => {
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(5));
    const thin = await thinDb(server, secret);
    const written = thin.insert(app.notes, { text: "then", done: false });
    await written.wait({ tier: "global" });
    await new Promise((resolve) => setTimeout(resolve, 20));
    const then = new Date();
    await new Promise((resolve) => setTimeout(resolve, 20));
    await thin.update(app.notes, written.value.id, { text: "now" }).wait({ tier: "global" });

    const local = await createLocalFirstDb(
      await localAccountConfig(server.appId, server.url, secret),
    );
    opened.push(local);
    for (const db of [thin, local]) {
      const past = await db.allAsOf(app.notes, then);
      expect(past.rows.map((row) => row.text)).toEqual(["then"]);
      expect(past.asOf).toEqual(then);
      const one = await db.oneAsOf(app.notes.where({ id: written.value.id }), then);
      expect(one.row?.text).toBe("then");
      expect((await db.all(app.notes, { tier: "remote" })).map((row) => row.text)).toEqual(["now"]);
      // Before anything was written, and after the server's latest commit.
      expect((await db.allAsOf(app.notes, 0)).rows).toEqual([]);
      const later = await db.allAsOf(app.notes, Date.now() + 60_000);
      expect(later.rows.map((row) => row.text)).toEqual(["now"]);
      expect(later.asOf.getTime()).toBeLessThanOrEqual(Date.now());
    }
  }, 60_000);

  // A first visit offline (or an outage): there is nothing to prefetch, and
  // holding the upgrade would keep a guest's writes in memory only.
  it("doesn't hold the upgrade for a server that doesn't answer", async () => {
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(6));
    const thin = await thinDb(server, secret);
    const unsubscribe = thin.subscribe(app.notes, () => undefined);
    await thin.insert(app.notes, { text: "before", done: false }).wait({ tier: "global" });
    const config = await localAccountConfig(server.appId, server.url, secret);
    await server.stop();
    const next = await createLocalFirstDb(config);
    opened.push(next);

    // Still connecting: the prefetch waits until the outage shows.
    const prefetch = prefetchThinQueries(thin, next);
    await expect.poll(() => thin.getSyncStatus().link.state, { timeout: 20_000 }).toBe("offline");
    await prefetch;
    // Offline already: it returns at once.
    await prefetchThinQueries(thin, next);
    unsubscribe();
  }, 60_000);

  it("upgrades with the server down, and a guest's write goes to the local store", async () => {
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(7));
    const thin = await thinDb(server, secret);
    const unsubscribe = thin.subscribe(app.notes, () => undefined);
    await thin.all(app.notes);
    const config = await localAccountConfig(server.appId, server.url, secret);
    await server.stop();

    const local = await upgradeToLocalFirst(thin, () => createLocalFirstDb(config));
    opened.push(local);
    unsubscribe();
    // Written while the server is still down: stored locally, and read back
    // without it.
    const { value: written } = local.insert(app.notes, { text: "offline guest", done: false });
    expect((await local.all(app.notes, { tier: "local-first" })).map((row) => row.id)).toContain(
      written.id,
    );
  }, 60_000);

  it("applies a splice made on the upgraded Db to the text the thin Db's unanswered writes made", async () => {
    // beta.7 release gate: keystrokes typed during the upgrade were lost.
    // The thin Db's last ones were still on their way to the server, so the
    // local-first store held a shorter text, and the next keystroke's
    // splice, at the end of the text the user sees, was past its end.
    const connections = holdConnections();
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(9));
    const thin = await thinDb(server, secret);
    const config = await localAccountConfig(server.appId, server.url, secret);
    const type = (db: Db, id: string, typed: string, key: string) =>
      db.update(
        app.notes,
        id,
        {},
        {
          applyDiffs: {
            text: {
              within: { from: 0, to: typed.length },
              splices: [{ at: typed.length, delete: 0, insert: key }],
            },
          },
        },
      );
    const { id } = await thin.insert(app.notes, { text: "", done: false }).wait({ tier: "global" });
    const unsubscribe = thin.subscribe(app.notes, () => undefined);
    await type(thin, id, "", "B").wait({ tier: "global" });
    // Still on their way to the server when the Db upgrades.
    connections.hold(thinConnection(thin.currentRuntime()));
    type(thin, id, "B", "r");
    type(thin, id, "Br", "i");

    const local = await upgradeToLocalFirst(thin, () => createLocalFirstDb(config));
    opened.push(local);
    let after;
    try {
      after = [type(local, id, "Bri", "d"), type(local, id, "Brid", "g")];
    } finally {
      connections.release();
    }
    // The thin Db is draining: its writes are waited on through `local`'s,
    // which run after them.
    for (const write of after) await write.wait({ tier: "global" });
    unsubscribe();

    expect((await local.all(app.notes)).map((row) => row.text)).toEqual(["Bridg"]);
    expect((await local.all(app.notes, { tier: "remote" })).map((row) => row.text)).toEqual([
      "Bridg",
    ]);
  }, 60_000);

  it("reports when the local-first client's writes stop waiting for the thin client's unanswered ones", async () => {
    // A half-dead link: connected, but nothing comes back. The local-first
    // client's writes don't wait for good; giving up is reported, since one
    // relative to a value those writes change may then fail.
    const connections = holdConnections();
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const server = await startServer();
    const thin = await thinDb(server);
    await thin.insert(app.notes, { text: "answered", done: false }).wait({ tier: "global" });
    const runtime = thin.currentRuntime() as ThinRuntime;
    expect(await runtime.writesHandedOff(50)).toBe("handed-off");
    expect(warn).not.toHaveBeenCalled();

    connections.hold(thinConnection(runtime));
    const unanswered = thin.insert(app.notes, { text: "unanswered", done: false });
    expect(thin.getSyncStatus().link.state).toBe("connected");
    expect(await runtime.writesHandedOff(50)).toBe("timed-out");
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]![0])).toContain(
      "its writes waited 0.05 s for the thin client's last 1 write(s) to reach the server",
    );
    connections.release();
    await unanswered.wait({ tier: "global" });
  }, 60_000);

  it("upgrades with the server down while a thin write waits for its answer", async () => {
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(8));
    const thin = await thinDb(server, secret);
    await thin.all(app.notes);
    const config = await localAccountConfig(server.appId, server.url, secret);
    await server.stop();
    // Never answered: the server is gone.
    const unanswered = thin.insert(app.notes, { text: "on the thin client", done: false });
    void unanswered.wait({ tier: "global" }).catch(() => {});
    const runtime = thin.currentRuntime() as ThinRuntime;
    const waiting = (runtime as unknown as { oneShots: Map<number, unknown> }).oneShots;
    const read = thin.all(app.notes).catch((error: unknown) => error);
    await expect.poll(() => waiting.size).toBe(2);

    // The thin Db's last uploads don't hold the upgrade.
    const local = await upgradeToLocalFirst(thin, () => createLocalFirstDb(config));
    opened.push(local);
    // A read that never reached the server ends, to be made again on `local`;
    // the write stays, to upload once the server is back.
    expect(causes(await read)[0]).toBe("ThinRequestNotSentError");
    expect(waiting.size).toBe(1);
    expect(() => thin.insert(app.notes, { text: "too late", done: false })).toThrow(
      /shutting down or closed/,
    );
    const { value: written } = local.insert(app.notes, { text: "after", done: false });
    expect((await local.all(app.notes, { tier: "local-first" })).map((row) => row.id)).toContain(
      written.id,
    );
    // Still waiting for the server, until `local` shuts down (a sign-out):
    // then the thin runtime closes too, and its write ends.
    await local.shutdown();
    await expect(unanswered.wait({ tier: "global" })).rejects.toThrow();
    await expect.poll(() => thin.currentRuntime()).toBeNull();
  }, 60_000);

  it("hands off the rows of confirmed inserts and updates, not of deletes", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const kept = db.insert(app.notes, { text: "kept", done: false });
    const gone = db.insert(app.notes, { text: "gone", done: false });
    await Promise.all([kept.wait({ tier: "global" }), gone.wait({ tier: "global" })]);
    const runtime = db.currentRuntime() as ThinRuntime;
    const handedOff: string[] = [];
    const confirmed = runtime.handOffWrittenRows(async (rows) => {
      handedOff.push(...rows.map((row) => row.id));
    });
    expect(confirmed.map((row) => row.id).sort()).toEqual([kept.value.id, gone.value.id].sort());

    await db.update(app.notes, kept.value.id, { done: true }).wait({ tier: "global" });
    await db.delete(app.notes, gone.value.id).wait({ tier: "global" });
    expect(handedOff).toEqual([kept.value.id]);
  });

  it("upgrades to local-first with the app's live queries already loaded", async () => {
    const server = await startServer();
    const secret = formatAuthSecret(new Uint8Array(32).fill(5));
    const thin = await thinDb(server, secret);
    const unsubscribe = thin.subscribe(app.notes, () => undefined);
    await thin.insert(app.notes, { text: "before the upgrade", done: false }).wait({
      tier: "global",
    });
    thin.insert(app.notes, { text: "while upgrading", done: false });

    const local = await upgradeToLocalFirst(thin, async () =>
      createLocalFirstDb(await localAccountConfig(server.appId, server.url, secret)),
    );
    opened.push(local);
    unsubscribe();

    // The first answer comes from the local store, without asking the server.
    const first = await new Promise<string[]>((resolve) => {
      const stop = local.subscribe(
        app.notes,
        (rows) => {
          stop();
          resolve(rows.map((row) => row.text).sort());
        },
        { tier: "local-first" },
      );
    });
    expect(first).toContain("before the upgrade");
    // The thin Db finished its writes before it shut down.
    expect((await local.all(app.notes, { tier: "remote" })).map((row) => row.text).sort()).toEqual([
      "before the upgrade",
      "while upgrading",
    ]);
    await expect(thin.all(app.notes)).rejects.toThrow(/shutting down or closed/);
  }, 60_000);

  it("commits a transaction's writes as one and discards a rolled-back one", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const committed = await db.transaction((tx) => {
      tx.insert(app.notes, { text: "first", done: false });
      tx.insert(app.notes, { text: "second", done: false });
      return "done";
    });
    expect(committed.value).toBe("done");
    await committed.wait({ tier: "global" });
    expect((await db.all(app.notes)).map((row) => row.text).sort()).toEqual(["first", "second"]);

    const discarded = db.beginTransaction();
    discarded.insert(app.notes, { text: "discarded", done: false });
    discarded.rollback();
    const serializable = await db.serializableTransaction((tx) => {
      tx.insert(app.notes, { text: "serializable", done: true });
    });
    await serializable.wait();
    expect((await db.all(app.notes)).map((row) => row.text).sort()).toEqual([
      "first",
      "second",
      "serializable",
    ]);
  }, 60_000);

  // The backend's session client holds the app's tables but none of its
  // policies: a partial-value update reads its base as that client holds
  // it, and the core checks the write as the session. Before, every one
  // failed at commit with "large-value cell is not observed".
  it("commits applyDiffs inside a transaction", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const note = db.insert(app.notes, { text: "Hello", done: false });
    await note.wait({ tier: "global" });
    const tx = db.beginTransaction();
    tx.update(
      app.notes,
      note.value.id,
      {},
      {
        applyDiffs: {
          text: { within: { from: 5, to: 5 }, splices: [{ at: 0, delete: 0, insert: "!" }] },
        },
      },
    );
    await tx.commit().wait({ tier: "global" });
    expect((await db.one(app.notes.where({ id: note.value.id })))?.text).toBe("Hello!");
  }, 60_000);

  it("reads its own staged writes inside a transaction", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const tx = db.beginTransaction();
    tx.insert(app.notes, { text: "staged", done: false });
    expect((await tx.all(app.notes)).map((row) => row.text)).toEqual(["staged"]);
    expect(await db.all(app.notes)).toEqual([]);
    await tx.commit().wait({ tier: "global" });
    expect((await db.all(app.notes)).map((row) => row.text)).toEqual(["staged"]);
  }, 60_000);

  it("writes and reads through branch views and frozen snapshots", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const original = db.insert(
      app.documents,
      { branch: "main", title: "Original" },
      { branch: "main" },
    );
    await original.wait({ tier: "global" });
    const snapshot = parseSnapshotRef(serializeSnapshotRef(await db.captureSnapshot()));
    await db
      .update(app.documents, original.value.id, { title: "Changed" }, { branch: "main" })
      .wait({ tier: "global" });

    const frozen = { branch: "draft", base: ["main", snapshot] } as const;
    expect(await db.one(app.documents, frozen)).toMatchObject({
      id: original.value.id,
      branch: "draft",
      title: "Original",
    });
    expect(await db.one(app.documents, { branch: "draft", base: "main" })).toMatchObject({
      title: "Changed",
    });
    await db
      .update(app.documents, original.value.id, { title: "Draft" }, frozen)
      .wait({ tier: "global" });
    expect(await db.one(app.documents, frozen)).toMatchObject({ title: "Draft" });
    expect(await db.one(app.documents, { branch: "main" })).toMatchObject({ title: "Changed" });
  }, 60_000);

  it("applies partial-value updates through a branch view, copying the inherited row", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const original = db.insert(
      app.documents,
      { branch: "main", title: "Hello world" },
      { branch: "main" },
    );
    await original.wait({ tier: "global" });
    const view = { branch: "draft", base: "main" } as const;
    await db
      .update(
        app.documents,
        original.value.id,
        {},
        {
          ...view,
          applyDiffs: {
            title: { within: { from: 5, to: 5 }, splices: [{ at: 0, delete: 0, insert: "," }] },
          },
        },
      )
      .wait({ tier: "global" });
    expect(await db.one(app.documents, view)).toMatchObject({
      branch: "draft",
      title: "Hello, world",
    });
    expect(await db.one(app.documents, { branch: "main" })).toMatchObject({
      title: "Hello world",
    });
  }, 60_000);

  // An older core (Jazz Cloud runs beta.0) negotiates no
  // FEATURE_THIN_VIEW_PARTIAL_UPDATES: the edit is refused here, unsent, and
  // the link keeps serving everything else.
  it("refuses a branch-view partial-value update when the server did not negotiate it", async () => {
    const server = await startServer();
    vi.spyOn(WebSocketCarrier.prototype, "features", "get").mockReturnValue(1 << 10);
    const db = await thinDb(server);
    const original = db.insert(
      app.documents,
      { branch: "main", title: "Hello world" },
      { branch: "main" },
    );
    await original.wait({ tier: "global" });
    const diff = {
      applyDiffs: {
        title: { within: { from: 5, to: 5 }, splices: [{ at: 0, delete: 0, insert: "," }] },
      },
    };
    expect(() =>
      db.update(app.documents, original.value.id, {}, { branch: "draft", base: "main", ...diff }),
    ).toThrow("in branch views are not supported by this Jazz server yet");
    // Nothing was written, and the link still serves ordinary writes.
    await db
      .update(app.documents, original.value.id, { title: "Hi world" }, { branch: "main" })
      .wait({ tier: "global" });
    expect(await db.one(app.documents, { branch: "draft", base: "main" })).toMatchObject({
      branch: "draft",
      title: "Hi world",
    });
  }, 60_000);

  // A server that answers without FEATURE_TEXT_AFFIX_PREDICATES can't decode
  // a starts/ends-with read: it is refused here, unsent; other reads go on.
  it("refuses a starts/ends-with read when the server did not negotiate it", async () => {
    const server = await startServer();
    const current = await thinDb(server);
    await current.insert(app.notes, { text: "Hello world", done: false }).wait({ tier: "global" });
    expect(
      (await current.all(app.notes.where({ text: { startsWith: "Hello" } }))).map(
        (row) => row.text,
      ),
    ).toEqual(["Hello world"]);

    vi.spyOn(WebSocketCarrier.prototype, "features", "get").mockReturnValue(1 << 10);
    const older = await thinDb(server);
    await older.insert(app.notes, { text: "Hi world", done: false }).wait({ tier: "global" });
    await expect(older.all(app.notes.where({ text: { endsWith: "world" } }))).rejects.toThrow(
      "a starts/ends-with predicate: not supported yet by this server",
    );
    expect(
      (await older.all(app.notes.where({ text: { contains: "world" } }))).map((row) => row.text),
    ).toEqual(["Hi world"]);
    // A live query is refused the same way.
    const errors: unknown[] = [];
    const unsubscribe = older.subscribe(app.notes.where({ text: { startsWith: "Hi" } }), {
      onUpdate: () => {},
      onError: (error) => errors.push(error),
    });
    await expect.poll(() => errors.length, { timeout: 10_000 }).toBe(1);
    expect(String(errors[0])).toContain(
      "a starts/ends-with predicate: not supported yet by this server",
    );
    unsubscribe();
  }, 60_000);

  // An OR group in a hand-built query reaches the
  // server, which ANDs it with the read policy: an alternative that holds
  // for every row does not show another user's notes; `{ or: [] }` holds
  // for none.
  it("an OR group in a thin read cannot widen the read policy", async () => {
    const server = await startServer();
    const alice = await thinDb(server);
    const bob = await thinDb(server);
    await alice.insert(app.notes, { text: "alice secret", done: false }).wait({ tier: "global" });
    await bob.insert(app.notes, { text: "bob note", done: false }).wait({ tier: "global" });
    const withConditions = (conditions: unknown[]) => {
      const query = app.notes.where({});
      const built = JSON.parse(query._build());
      built.conditions = conditions;
      return Object.assign(Object.create(Object.getPrototypeOf(query)), query, {
        _build: () => JSON.stringify(built),
      }) as typeof query;
    };
    const texts = async (conditions: unknown[]) =>
      (await bob.all(withConditions(conditions))).map((row) => row.text).sort();
    expect(await texts([{ or: [[]] }])).toEqual(["bob note"]);
    expect(
      await texts([
        {
          or: [
            [{ column: "text", op: "startsWith", value: "alice" }],
            [{ column: "text", op: "endsWith", value: "" }],
          ],
        },
      ]),
    ).toEqual(["bob note"]);
    expect(await texts([{ or: [] }])).toEqual([]);
    expect(await texts([{ or: [[{ column: "text", op: "startsWith", value: "%" }]] }])).toEqual([]);
  }, 60_000);

  // As for an encrypted refusal: once a transaction's branch-view edit is
  // refused, the transaction can only roll back, even if the caller caught
  // the throw, so nothing of it is applied.
  it("refuses the whole transaction when its branch-view partial-value edit is refused", async () => {
    const server = await startServer();
    vi.spyOn(WebSocketCarrier.prototype, "features", "get").mockReturnValue(1 << 10);
    const db = await thinDb(server);
    const original = db.insert(
      app.documents,
      { branch: "main", title: "Hello world" },
      { branch: "main" },
    );
    await original.wait({ tier: "global" });
    const tx = db.beginTransaction();
    tx.insert(app.notes, { text: "staged beside the edit", done: false });
    expect(() =>
      tx.update(
        app.documents,
        original.value.id,
        {},
        {
          branch: "draft",
          base: "main",
          applyDiffs: {
            title: { within: { from: 5, to: 5 }, splices: [{ at: 0, delete: 0, insert: "," }] },
          },
        },
      ),
    ).toThrow("in branch views are not supported by this Jazz server yet");
    const committed = await Promise.resolve()
      .then(() => tx.commit().wait({ tier: "global" }))
      .then(
        () => undefined,
        (failure: unknown) => failure,
      );
    expect(String(committed)).toMatch(/not supported by this Jazz server yet/);
    expect(await db.all(app.notes)).toEqual([]);
    expect(await db.one(app.documents, { branch: "draft", base: "main" })).toMatchObject({
      title: "Hello world",
    });
  }, 60_000);

  // The send-time gate: an edit queued while offline is judged against the
  // link it would go out on. An older core cannot decode thin op tag 18 and
  // would close the whole link (`thin_malformed`), so the edit is refused,
  // unsent, and the link reconnects and serves on.
  it("refuses unsent a branch-view edit queued offline when the next link is to an older core", async () => {
    const opTags = (frames: Uint8Array[]): number[] =>
      frames.flatMap((frame) => {
        const reader = new PostcardReader(frame);
        if (Number(reader.u64()) !== 4) return [];
        reader.u64();
        return [Number(reader.u64())];
      });
    const first = await startServer();
    const port = Number(new URL(first.url).port);
    const db = await thinDb(first);
    const original = db.insert(
      app.documents,
      { branch: "main", title: "Hello world" },
      { branch: "main" },
    );
    await original.wait({ tier: "global" });
    const sent: Uint8Array[] = [];
    const prototype = ThinRuntime.prototype as unknown as {
      sendFrame: (...args: unknown[]) => boolean;
    };
    const sendFrame = prototype.sendFrame;
    vi.spyOn(prototype, "sendFrame").mockImplementation(function (this: unknown, ...args) {
      sent.push(args[1] as Uint8Array);
      return sendFrame.apply(this, args);
    });
    await first.stop();
    await expect
      .poll(() => db.getSyncStatus().link.state, { timeout: 5_000 })
      .not.toBe("connected");
    // The next link negotiates an older core's features: no bit 16.
    vi.spyOn(WebSocketCarrier.prototype, "features", "get").mockReturnValue(1 << 10);
    const edit = db.update(
      app.documents,
      original.value.id,
      {},
      {
        branch: "draft",
        base: "main",
        applyDiffs: {
          title: { within: { from: 5, to: 5 }, splices: [{ at: 0, delete: 0, insert: "," }] },
        },
      },
    );
    server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true }, port });
    const error = await edit.wait({ tier: "global" }).then(
      () => undefined,
      (failure: unknown) => failure,
    );
    expect(String(error)).toMatch(/not supported by this Jazz server yet/);
    expect(opTags(sent)).not.toContain(18);
    await expect.poll(() => db.getSyncStatus().link.state, { timeout: 10_000 }).toBe("connected");
  }, 60_000);

  it("keeps each user's live queries to that user's rows", async () => {
    const server = await startServer();
    const alice = await thinDb(server);
    const bob = await thinDb(server);
    const seen = { alice: [] as string[][], bob: [] as string[][] };
    const stopAlice = alice.subscribe(app.notes, (rows) =>
      seen.alice.push(rows.map((row) => row.text).sort()),
    );
    const stopBob = bob.subscribe(app.notes, (rows) =>
      seen.bob.push(rows.map((row) => row.text).sort()),
    );
    await bob.insert(app.notes, { text: "bob's", done: false }).wait({ tier: "global" });
    await alice.insert(app.notes, { text: "alice's", done: false }).wait({ tier: "global" });
    await expect.poll(() => seen.alice.at(-1), { timeout: 10_000 }).toEqual(["alice's"]);
    await expect.poll(() => seen.bob.at(-1), { timeout: 10_000 }).toEqual(["bob's"]);
    expect(seen.alice.flat()).not.toContain("bob's");
    expect(seen.bob.flat()).not.toContain("alice's");
    stopAlice();
    stopBob();
  }, 60_000);

  it("applies the same cursor to a thin read and subscription", async () => {
    const db = await thinDb(await startServer());
    for (const text of ["first", "second", "third"]) {
      await db.insert(app.notes, { text, done: false }).wait({ tier: "global" });
    }
    const ordered = app.notes.orderBy("id");
    const rows = await db.all(ordered);
    expect(rows).toHaveLength(3);
    const page = ordered.after(rows[0]!).limit(1);
    expect(await db.all(page)).toEqual(rows.slice(1, 2));
    let ids: string[] = [];
    const stop = db.subscribe(page, (next) => {
      ids = next.map((row) => row.id);
    });
    try {
      await expect.poll(() => ids).toEqual([rows[1]!.id]);
    } finally {
      stop();
    }
  });

  it("reopens live queries after a reconnect, replacing what they delivered", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const deliveries: string[][] = [];
    const stop = db.subscribe(app.notes, (rows) => deliveries.push(rows.map((row) => row.text)));
    await db.insert(app.notes, { text: "before", done: false }).wait({ tier: "global" });
    await expect.poll(() => deliveries.at(-1), { timeout: 10_000 }).toEqual(["before"]);

    reconnect(db);
    await db.insert(app.notes, { text: "after", done: false }).wait({ tier: "global" });
    // The reopened query's first answer replaces the rows, not adds to them.
    await expect
      .poll(() => deliveries.at(-1)?.slice().sort(), { timeout: 10_000 })
      .toEqual(["after", "before"]);
    expect(deliveries.every((rows) => new Set(rows).size === rows.length)).toBe(true);
    stop();
  }, 60_000);

  // Pipelined handshake: the schema and the live queries go out right behind
  // the hello, and the server serves them in order once it admitted the
  // connection, so the first results arrive one round trip after the socket
  // opens (SPEC §8.1.2, §8.14).
  it("sends its schema and live queries right behind its hello, and the server serves them in order", async () => {
    const server = await startServer();
    const writer = await thinDb(server, formatAuthSecret(new Uint8Array(32).fill(0x51)));
    await writer.insert(app.notes, { text: "there", done: false }).wait({ tier: "global" });
    const sent = recordSentAhead();
    const db = await thinDb(server, formatAuthSecret(new Uint8Array(32).fill(0x51)));
    const notes: string[][] = [];
    const done: boolean[][] = [];
    const stopNotes = db.subscribe(app.notes, (rows) => notes.push(rows.map((row) => row.text)));
    const stopDone = db.subscribe(app.notes.where({ done: false }), (rows) =>
      done.push(rows.map((row) => row.done)),
    );
    await expect.poll(() => notes.at(-1), { timeout: 10_000 }).toEqual(["there"]);
    await expect.poll(() => done.at(-1), { timeout: 10_000 }).toEqual([false]);

    const carriers = [...new Set(sent.map((frame) => frame.carrier))];
    expect(carriers).toHaveLength(1);
    // All three went out before the server's hello, the schema first.
    expect(sent.map(({ op, negotiated }) => [op, negotiated])).toEqual([
      ["schema", false],
      ["subscribe", false],
      ["subscribe", false],
    ]);
    expect(db.getSyncStatus().link).toEqual({ state: "connected" });

    // Requests after the bind go out as before, and live queries stay live.
    await db.insert(app.notes, { text: "here", done: true }).wait({ tier: "global" });
    await expect
      .poll(() => notes.at(-1)?.slice().sort(), { timeout: 10_000 })
      .toEqual(["here", "there"]);
    expect(sent.filter(({ op }) => op === "subscribe")).toHaveLength(2);
    stopNotes();
    stopDone();
  }, 60_000);

  it("opens each live query once per connection, also across reconnects", async () => {
    const server = await startServer();
    const sent = recordSentAhead();
    const db = await thinDb(server);
    const deliveries: string[][] = [];
    const stop = db.subscribe(app.notes, (rows) => deliveries.push(rows.map((row) => row.text)));
    await db.insert(app.notes, { text: "before", done: false }).wait({ tier: "global" });
    await expect.poll(() => deliveries.at(-1), { timeout: 10_000 }).toEqual(["before"]);
    // A live query opened after the schema was bound goes out once too.
    const later: string[][] = [];
    const stopLater = db.subscribe(app.notes, (rows) => later.push(rows.map((row) => row.text)));
    await expect.poll(() => later.at(-1), { timeout: 10_000 }).toEqual(["before"]);

    reconnect(db);
    await db.insert(app.notes, { text: "after", done: false }).wait({ tier: "global" });
    await expect
      .poll(() => deliveries.at(-1)?.slice().sort(), { timeout: 10_000 })
      .toEqual(["after", "before"]);
    await expect
      .poll(() => later.at(-1)?.slice().sort(), { timeout: 10_000 })
      .toEqual(["after", "before"]);
    expect(deliveries.every((rows) => new Set(rows).size === rows.length)).toBe(true);

    const perCarrier = new Map<unknown, string[]>();
    for (const { carrier, op } of sent) {
      perCarrier.set(carrier, [...(perCarrier.get(carrier) ?? []), op]);
    }
    const [first, second] = [...perCarrier.values()];
    expect(perCarrier.size).toBe(2);
    expect(first!.filter((op) => op === "subscribe")).toHaveLength(2);
    // The new connection sends the schema and both live queries ahead again.
    expect(second!.slice(0, 3)).toEqual(["schema", "subscribe", "subscribe"]);
    expect(second!.filter((op) => op === "subscribe")).toHaveLength(2);
    stop();
    stopLater();
  }, 60_000);

  it("takes nothing sent ahead on a connection the server refuses, and sends it again on the next", async () => {
    const server = await startServer({ maxConnectionsPerUser: 1 });
    const secret = formatAuthSecret(new Uint8Array(32).fill(0x43));
    const first = await thinDb(server, secret);
    await first.insert(app.notes, { text: "mine", done: false }).wait({ tier: "global" });

    const sent = recordSentAhead();
    const second = await thinDb(server, secret);
    const deliveries: string[][] = [];
    const errors: Error[] = [];
    const stop = second.subscribe(app.notes, {
      onUpdate: (rows) => deliveries.push(rows.map((row) => row.text)),
      onError: (error) => errors.push(error),
    });
    // Refused before its hello (the user is at the cap), with the schema
    // and a live query already sent: nothing is answered, and it retries.
    await expect
      .poll(() => second.getSyncStatus().lastError?.message ?? "", { timeout: 10_000 })
      .toMatch(/connection cap per user/);
    expect(sent.filter(({ negotiated }) => negotiated)).toEqual([]);
    expect(deliveries).toEqual([]);
    expect(errors).toEqual([]);

    opened.splice(opened.indexOf(first), 1);
    await first.shutdown();
    await expect.poll(() => deliveries.at(-1), { timeout: 15_000 }).toEqual(["mine"]);
    expect(errors).toEqual([]);
    // Each connection sent the schema and the live query once, in order.
    const perCarrier = new Map<unknown, string[]>();
    for (const { carrier, op } of sent) {
      perCarrier.set(carrier, [...(perCarrier.get(carrier) ?? []), op]);
    }
    expect(perCarrier.size).toBeGreaterThan(1);
    for (const ops of perCarrier.values()) expect(ops).toEqual(["schema", "subscribe"]);
    stop();
  }, 60_000);

  it("closes a live query unsubscribed before its schema's answer, right behind it", async () => {
    const server = await startServer();
    const sent = recordSentAhead();
    const db = await thinDb(server);
    const dropped: unknown[] = [];
    const stopDropped = db.subscribe(app.notes, (rows) => dropped.push(rows));
    stopDropped();
    const kept: string[][] = [];
    const stopKept = db.subscribe(app.notes, (rows) => kept.push(rows.map((row) => row.text)));
    await db.insert(app.notes, { text: "seen", done: false }).wait({ tier: "global" });
    await expect.poll(() => kept.at(-1), { timeout: 10_000 }).toEqual(["seen"]);
    expect(dropped).toEqual([]);
    expect(sent.slice(0, 3).map(({ op }) => op)).toEqual(["schema", "subscribe", "unsubscribe"]);
    expect(sent.filter(({ op }) => op === "subscribe")).toHaveLength(2);
    stopKept();
  }, 60_000);

  it("ends a live query sent ahead of a schema the server refuses with that refusal", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const stale = testApp({
      tables: { notes: { columns: { text: "string", done: "boolean", extra: "string" } } },
    });
    const sent = recordSentAhead();
    let liveError: Error | undefined;
    const updates: unknown[] = [];
    const stop = db.subscribe(stale.notes, {
      onUpdate: (rows) => updates.push(rows),
      onError: (error) => (liveError = error),
    });
    await expect.poll(() => liveError, { timeout: 10_000 }).toBeDefined();
    // The schema's answer came first, not the live query's own refusal of a
    // session that declared no schema.
    expect(liveError).toMatchObject({ code: "SchemaNotDeployed" });
    expect(updates).toEqual([]);
    expect(sent.slice(0, 2).map(({ op }) => op)).toEqual(["schema", "subscribe"]);
    expect(db.getSyncStatus().link).toMatchObject({ state: "offline", reason: "stopped" });
    stop();
  }, 60_000);

  it("reports its link: connected, then offline once an outage lasts", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    expect(db.getSyncStatus().link).toEqual({ state: "connected" });
    const links: string[] = [];
    db.onSyncStatusChange(({ link }) =>
      links.push(link.state === "offline" ? `offline ${link.reason}` : link.state),
    );

    // The server goes away: a short blip reads as connecting, a lasting
    // outage as offline.
    await server.stop();
    await expect.poll(() => db.getSyncStatus().link.state, { timeout: 5_000 }).toBe("connecting");
    await expect
      .poll(() => db.getSyncStatus().link, { timeout: 20_000 })
      .toEqual({ state: "offline", reason: "network", retrying: true });
    // Never offline for another reason on the way.
    expect(links.at(-1)).toBe("offline network");
    expect(links.filter((link) => link.startsWith("offline"))).toEqual(["offline network"]);
  }, 60_000);

  // R42: tabs of one user past the server's connection cap per user. Before,
  // the server evicted the oldest tab, which reconnected and evicted the next
  // one, in a loop of hundreds of reconnects a minute that the app never saw.
  // Now the tab past the cap waits, reports the cap as its link's failure,
  // and joins once a slot frees; the tabs already in are never disturbed.
  it("a tab past the connection cap per user waits, names the cap, and joins when a tab closes", async () => {
    const server = await startServer({ maxConnectionsPerUser: 2 });
    const secret = formatAuthSecret(new Uint8Array(32).fill(0x42));
    const tabs = [await thinDb(server, secret), await thinDb(server, secret)];
    const drops: string[] = [];
    for (const [index, tab] of tabs.entries()) {
      await tab.insert(app.notes, { text: `tab ${index}`, done: false }).wait({ tier: "global" });
      expect(tab.getSyncStatus().link).toEqual({ state: "connected" });
      tab.onSyncStatusChange(({ link }) => {
        if (link.state !== "connected") drops.push(`tab ${index}: ${link.state}`);
      });
    }

    const extra = await thinDb(server, secret);
    const unsubscribe = extra.subscribe(app.notes, () => undefined);
    await expect
      .poll(() => extra.getSyncStatus().link, { timeout: 10_000 })
      .toEqual({ state: "offline", reason: "network", retrying: true });
    expect(extra.getSyncStatus().lastError).toMatchObject({
      kind: "network",
      message: expect.stringContaining("connection cap per user"),
    });
    // Its retries back off and never disturb the tabs that are in.
    await new Promise((resolve) => setTimeout(resolve, 3_000));
    expect(drops).toEqual([]);
    for (const tab of tabs) expect(tab.getSyncStatus().link).toEqual({ state: "connected" });

    // A tab closes: the waiting one joins, and the other tab stays in.
    const closing = tabs.pop()!;
    opened.splice(opened.indexOf(closing), 1);
    await closing.shutdown();
    await expect
      .poll(() => extra.getSyncStatus().link, { timeout: 15_000 })
      .toEqual({ state: "connected" });
    expect(drops.filter((drop) => drop.startsWith("tab 0"))).toEqual([]);
    unsubscribe();
  }, 60_000);

  it("sends a write again when its answer is lost with the connection, and the server writes it once", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    // The server commits each write, but the first answer to each never
    // arrives: its connection drops as it comes in.
    const internals = runtime as unknown as {
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    const receive = internals.receive.bind(runtime);
    let drops = 2;
    internals.receive = (carrier, piece) => {
      if (drops > 0 && isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        drops -= 1;
        internals.lost(carrier, {
          code: "websocket_closed",
          retry: "later",
          message: "the answer was lost",
        });
        return;
      }
      receive(carrier, piece);
    };

    const inserted = db.insert(app.notes, { text: "in flight", done: false });
    await inserted.wait({ tier: "global" });
    await db.update(app.notes, inserted.value.id, { done: true }).wait({ tier: "global" });
    expect(drops).toBe(0);

    const rows = await db.all(app.notes);
    expect(rows.map((row) => [row.text, row.done]).sort()).toEqual([
      ["first", false],
      ["in flight", true],
    ]);
    expect(runtime.pendingUploadCount()).toBe(0);
  }, 60_000);

  it("still sends a write again just inside its resend window, and the server writes it once", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    // The runtime's clock, moved by the test: the answer is lost a moment
    // before the window closes.
    const realNow = Date.now.bind(Date);
    let skew = 0;
    vi.spyOn(Date, "now").mockImplementation(() => realNow() + skew);
    const internals = runtime as unknown as {
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    const receive = internals.receive.bind(runtime);
    let dropped = false;
    internals.receive = (carrier, piece) => {
      if (!dropped && isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        dropped = true;
        skew = THIN_WRITE_RESEND_WINDOW_MS - 5_000;
        internals.lost(carrier, { code: "websocket_closed", retry: "later", message: "lost" });
        return;
      }
      receive(carrier, piece);
    };

    const inserted = db.insert(app.notes, { text: "in flight", done: false });
    await inserted.wait({ tier: "global" });
    expect(dropped).toBe(true);
    const rows = await db.all(app.notes);
    expect(rows.map((row) => row.text).sort()).toEqual(["first", "in flight"]);
    expect(runtime.pendingUploadCount()).toBe(0);
  }, 60_000);

  it("does not send a write again once its resend window has passed, and its fate is unknown", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const realNow = Date.now.bind(Date);
    let skew = 0;
    vi.spyOn(Date, "now").mockImplementation(() => realNow() + skew);
    const internals = runtime as unknown as {
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    // The write's answer is lost with a connection that drops ten minutes
    // after it was first sent.
    const receive = internals.receive.bind(runtime);
    let written = 0;
    internals.receive = (carrier, piece) => {
      if (isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        written += 1;
        skew = THIN_WRITE_RESEND_WINDOW_MS;
        internals.lost(carrier, { code: "websocket_closed", retry: "later", message: "lost" });
        return;
      }
      receive(carrier, piece);
    };

    const write = db.insert(app.notes, { text: "in flight", done: false });
    const error = await write.wait({ tier: "global" }).catch((cause: unknown) => cause);
    expect(error).toMatchObject({
      name: "ThinConnectionLostError",
      message: expect.stringContaining("not sent again"),
    });
    // Sent once only: no resend came back answered.
    expect(written).toBe(1);
    expect(runtime.pendingUploadCount()).toBe(0);
  }, 60_000);

  it("ends a write waiting offline to go out again once its resend window passes", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      open(): void;
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    // The answer is lost, and the client stays offline: it never connects
    // again while the test's clock moves past the window.
    const receive = internals.receive.bind(runtime);
    let lost!: () => void;
    const answerLost = new Promise<void>((resolve) => (lost = resolve));
    internals.receive = (carrier, piece) => {
      if (isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        internals.open = () => undefined;
        vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
        internals.lost(carrier, { code: "websocket_closed", retry: "later", message: "lost" });
        lost();
        return;
      }
      receive(carrier, piece);
    };

    const write = db.insert(app.notes, { text: "in flight", done: false });
    const outcome = write.wait({ tier: "global" }).catch((cause: unknown) => cause);
    await answerLost;
    let settled = false;
    void outcome.then(() => (settled = true));
    await vi.advanceTimersByTimeAsync(THIN_WRITE_RESEND_WINDOW_MS - 1_000);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(1_000);
    vi.useRealTimers();
    expect(await outcome).toMatchObject({
      name: "ThinConnectionLostError",
      message: expect.stringContaining("not sent again"),
    });
  }, 60_000);

  it("does not send a write again under a new credential, which may name another user", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    // The write's answer is lost with its connection; before the client
    // reconnects, the app hands it a new credential.
    const internals = runtime as unknown as {
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    const receive = internals.receive.bind(runtime);
    let dropped = false;
    internals.receive = (carrier, piece) => {
      if (!dropped && isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        dropped = true;
        internals.lost(carrier, {
          code: "websocket_closed",
          retry: "later",
          message: "the answer was lost",
        });
        reconnect(db);
        return;
      }
      receive(carrier, piece);
    };

    const write = db.insert(app.notes, { text: "in flight", done: false });
    // It may have committed as the old user, so it ends with its fate unknown.
    await expect(write.wait({ tier: "global" })).rejects.toThrow();
    expect(dropped).toBe(true);
    expect(runtime.pendingUploadCount()).toBe(0);
    // The connection the new credential opened serves the next write.
    await db.insert(app.notes, { text: "after", done: false }).wait({ tier: "global" });
    expect((await db.all(app.notes)).map((row) => row.text).sort()).toEqual([
      "after",
      "first",
      "in flight",
    ]);
  }, 60_000);

  it("does not send a write again when connect() names another credential", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      url: string;
      authJson: string;
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    const receive = internals.receive.bind(runtime);
    let dropped = false;
    internals.receive = (carrier, piece) => {
      if (!dropped && isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        dropped = true;
        internals.lost(carrier, {
          code: "websocket_closed",
          retry: "later",
          message: "the answer was lost",
        });
        // Before it reconnects, it is connected again with a credential of
        // its own (here the same one, spelled differently).
        runtime.connect(internals.url, JSON.stringify(JSON.parse(internals.authJson), null, 1));
        return;
      }
      receive(carrier, piece);
    };

    const write = db.insert(app.notes, { text: "in flight", done: false });
    await expect(write.wait({ tier: "global" })).rejects.toThrow();
    expect(dropped).toBe(true);
    expect(runtime.pendingUploadCount()).toBe(0);
    await db.insert(app.notes, { text: "after", done: false }).wait({ tier: "global" });
    expect((await db.all(app.notes)).map((row) => row.text).sort()).toEqual([
      "after",
      "first",
      "in flight",
    ]);
  }, 60_000);

  it("gives up a write in flight when the app goes offline, so waiting for sync ends", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;

    // Sent, not answered yet: the app's offline toggle cuts the connection.
    const write = db.insert(app.notes, { text: "in flight", done: false });
    await db.disconnect();

    // It may have committed, so it is not sent again: its fate is unknown.
    await expect(write.wait({ tier: "global" })).rejects.toThrow();
    expect(runtime.pendingUploadCount()).toBe(0);
    await db.waitForSync({ timeoutMs: 1_000 });
  }, 60_000);

  it("waits for sync past a rejected write the app already had", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const other = await thinDb(server);
    const theirs = await other
      .insert(app.notes, { text: "theirs", done: false })
      .wait({ tier: "global" });
    // Only the row's creator may update it: the server rejects this.
    await expect(
      db.update(app.notes, theirs.id, { done: true }).wait({ tier: "global" }),
    ).rejects.toThrow();
    await expect(db.waitForSync({ timeoutMs: 5_000 })).resolves.toBeUndefined();
    // The sync status counts it and names it as the last error.
    expect(db.getSyncStatus()).toMatchObject({
      pendingUploads: 0,
      oldestPendingAt: null,
      rejected: 1,
      lastError: { kind: "rejected", at: expect.any(Number) },
    });

    // A write waiting for its answer says since when.
    const before = Date.now();
    const mine = db.insert(app.notes, { text: "mine", done: false });
    const waiting = db.getSyncStatus();
    expect(waiting.pendingUploads).toBe(1);
    expect(waiting.oldestPendingAt).toBeGreaterThanOrEqual(before);
    await mine.wait({ tier: "global" });
    await expect(db.waitForSync({ timeoutMs: 5_000 })).resolves.toBeUndefined();
    expect(db.getSyncStatus()).toMatchObject({ oldestPendingAt: null, rejected: 1 });
  }, 60_000);

  it("fails reads and writes once the server can't serve its schema, instead of hanging", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    // A bundle built against a schema this server doesn't have.
    const stale = testApp({
      tables: { notes: { columns: { text: "string", done: "boolean", extra: "string" } } },
    });
    const notDeployed = { name: "ThinRemoteError", code: "SchemaNotDeployed" };
    await expect(db.all(stale.notes)).rejects.toMatchObject(notDeployed);
    await expect(
      db.insert(stale.notes, { text: "x", done: false, extra: "y" }).wait({ tier: "global" }),
    ).rejects.toMatchObject(notDeployed);
    expect(db.getSyncStatus().link).toMatchObject({ state: "offline", reason: "stopped" });
  }, 60_000);

  it("ends requests never sent when it closes, so none of them hangs", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    await server.stop();
    await expect
      .poll(() => db.getSyncStatus().link.state, { timeout: 5_000 })
      .not.toBe("connected");

    // Made while the server is down: they wait for a connection.
    const read = db.all(app.notes);
    const write = db.insert(app.notes, { text: "unsent", done: false });
    const waiting = (runtime as unknown as { oneShots: Map<number, unknown> }).oneShots;
    await expect.poll(() => waiting.size).toBe(2);
    runtime.close();
    const readError = await read.catch((error: unknown) => error);
    // What lets the Db ask its successor (see `Db.all`).
    expect(causes(readError)).toContain("RuntimeClosedError");
    // Never sent, so it certainly didn't commit: not an unknown outcome.
    const writeError = await write.wait({ tier: "global" }).catch((error: unknown) => error);
    expect(causes(writeError)[0]).toBe("ThinRequestNotSentError");
  }, 60_000);

  it("ends reads at a hand-over, also those reaching it later, but not a transaction's", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const waiting = (runtime as unknown as { oneShots: Map<number, { op: { type: string } }> })
      .oneShots;
    await server.stop();
    await expect
      .poll(() => db.getSyncStatus().link.state, { timeout: 5_000 })
      .not.toBe("connected");
    // Begun while the server is down: all of it waits for a connection.
    const tx = db.beginTransaction();
    tx.insert(app.notes, { text: "staged", done: false });

    const before = db.all(app.notes).catch((error: unknown) => error);
    const inTransaction = tx.all(app.notes).catch((error: unknown) => error);
    await expect
      .poll(() => [...waiting.values()].filter((o) => o.op.type === "query").length)
      .toBe(2);
    runtime.endUnsentReads();
    expect(causes(await before)).toEqual(["ThinRequestNotSentError", "RuntimeClosedError"]);
    // A read on its way when the Db handed over ends the same way.
    expect(causes(await db.all(app.notes).catch((error: unknown) => error))[0]).toBe(
      "ThinRequestNotSentError",
    );
    // The transaction's read still waits: its successor can't serve it.
    expect([...waiting.values()].map((o) => o.op.type)).toContain("query");
    runtime.close();
    // It ends only with the runtime, not at the hand-over.
    expect(String(await inTransaction)).toMatch(/closed/);
  }, 60_000);

  it("reports a never-sent write nobody waits for as not sent", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const codes: string[] = [];
    db.onMutationError((event) => codes.push(event.code));
    await server.stop();
    await expect
      .poll(() => db.getSyncStatus().link.state, { timeout: 5_000 })
      .not.toBe("connected");
    db.insert(app.notes, { text: "unsent", done: false });
    runtime.close();
    await expect.poll(() => codes).toEqual(["not_sent"]);
  }, 60_000);

  it("ends a write waiting to go out again with its fate unknown when the runtime stops for good", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      carrier: unknown;
      receive(carrier: unknown, piece: Uint8Array): void;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
      fatal(error: Error): void;
    };
    // The write is sent, and its answer is lost with the connection: it waits
    // to go out again. Then the server refuses the next connection for good.
    const receive = internals.receive.bind(runtime);
    let dropped = false;
    internals.receive = (carrier, piece) => {
      if (!dropped && isThinResponse(piece) && decodeThinResponse(piece).body.type === "written") {
        dropped = true;
        internals.lost(carrier, { code: "websocket_closed", retry: "later", message: "lost" });
        internals.fatal(Object.assign(new Error("not deployed"), { name: "ThinRemoteError" }));
        return;
      }
      receive(carrier, piece);
    };
    const write = db.insert(app.notes, { text: "in flight", done: false });
    const error = await write.wait({ tier: "global" }).catch((cause: unknown) => cause);
    expect(dropped).toBe(true);
    // It may have committed: its fate is unknown, not the server's rejection.
    expect(error).toMatchObject({
      name: "ThinConnectionLostError",
      cause: { name: "ThinRemoteError" },
    });
  }, 60_000);

  it("ends requests waiting for a connection on an error that never retries", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      carrier: unknown;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    let liveError: Error | undefined;
    const unsubscribe = db.subscribe(app.notes, {
      onUpdate: () => undefined,
      onError: (error) => (liveError = error),
    });
    await db.disconnect();
    const read = db.all(app.notes);
    const write = db.insert(app.notes, { text: "unsent", done: false });
    // The connection that would send it ends with a terminal error.
    await db.reconnect().catch(() => {});
    internals.lost(internals.carrier, {
      code: "malformed_frame",
      retry: "never",
      message: "for good",
    });
    await expect(read).rejects.toThrow(/for good/);
    // Never sent, so it certainly didn't commit.
    const writeError = await write.wait({ tier: "global" }).catch((error: unknown) => error);
    expect(causes(writeError)[0]).toBe("ThinRequestNotSentError");
    expect(String(writeError)).toMatch(/for good/);
    // A live query ends on it too, as on any fatal error.
    await expect.poll(() => liveError?.message).toMatch(/for good/);
    unsubscribe();
    expect(db.getSyncStatus().link).toMatchObject({ state: "offline", reason: "stopped" });
  }, 60_000);

  // #5927 R10: the link decides by the error's code. A malformed frame the
  // server says to retry `later` cannot succeed by retrying, so the thin
  // client stops, as every other host does, instead of reconnecting forever.
  it("stops on a malformed frame even when the server says to retry later", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      carrier: unknown;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    internals.lost(internals.carrier, {
      code: "malformed_frame",
      retry: "later",
      message: "bad envelope",
    });
    expect(db.getSyncStatus().link).toMatchObject({ state: "offline", reason: "stopped" });
    await expect(db.all(app.notes)).rejects.toThrow(/bad envelope/);
  }, 60_000);

  // An `auth_failed` with a retry this client doesn't know comes from a newer
  // server: it is retried like any refusal, never taken as a refused
  // credential that waits for a new one (native clients can't decode it).
  it("retries a refusal whose retry it doesn't know instead of waiting for a credential", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      carrier: unknown;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    internals.lost(internals.carrier, {
      code: "auth_failed",
      retry: "unknown:9",
      message: "token expired",
    });
    const link = db.getSyncStatus().link;
    expect(link).not.toMatchObject({ reason: "auth" });
    expect(link).toMatchObject({ retrying: true });
    // It reconnects with the same credential.
    await expect.poll(() => db.getSyncStatus().link.state).toBe("connected");
  }, 60_000);

  // E12: a sign-out drains writes with `shutdown({ waitForSync: true })`.
  // Once the server refuses the sign-in (the user's access was revoked),
  // nothing answers a write that waits to go out, and nothing renews a
  // stopping runtime's credential: the drain fails instead of hanging, and
  // the write ends saying why, not that it timed out.
  it("fails the shutdown drain while the server refuses its sign-in, and says so to the write", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.insert(app.notes, { text: "first", done: false }).wait({ tier: "global" });
    const runtime = db.currentRuntime() as ThinRuntime;
    const internals = runtime as unknown as {
      carrier: unknown;
      lost(carrier: unknown, error: { code: string; retry: string; message: string }): void;
    };
    internals.lost(internals.carrier, {
      code: "auth_failed",
      retry: "never",
      message: "session revoked: revokeUser",
    });
    expect(db.getSyncStatus().link).toMatchObject({ state: "offline", reason: "auth" });
    const write = db.insert(app.notes, { text: "after the ban", done: false });
    const outcome = write.wait({ tier: "global" }).catch((error: unknown) => error);
    await expect.poll(() => db.getSyncStatus().pendingUploads).toBe(1);
    // The upgrade's drain runs beside the app, which may still renew the
    // credential: it waits through the refusal until the app shuts down
    // (`endStreamWait` aborts its signal), and then fails too.
    const appRunning = new AbortController();
    let upgradeDrain: unknown = "pending";
    void runtime.waitForPendingWrites("global", { inFlightStreams: appRunning.signal }).then(
      () => (upgradeDrain = "drained"),
      (error: unknown) => (upgradeDrain = error),
    );
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(upgradeDrain).toBe("pending");
    appRunning.abort();
    await expect
      .poll(() => upgradeDrain)
      .toMatchObject({ message: expect.stringMatching(/refused this client's sign-in/) });
    // A drain that waits through the refusal would never settle.
    await expect(db.shutdown({ waitForSync: true })).rejects.toMatchObject({
      name: "GracefulShutdownSyncError",
    });
    // `waitForSync` still waits: the app may renew the credential.
    let synced = false;
    void db.waitForSync().then(
      () => (synced = true),
      () => (synced = true),
    );
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(synced).toBe(false);
    await db.shutdown();
    const error = (await outcome) as Error;
    expect(error.name).toBe("ThinRequestNotSentError");
    expect(error.message).toMatch(
      /the server refused this client's sign-in \(auth_failed: session revoked: revokeUser\)/,
    );
  }, 60_000);

  // band-chat's room dialog commits a hand-built transaction, and the
  // session's local-first upgrade can drain this Db right then: the drain
  // must wait for that commit, which becomes a write only once its staged
  // requests are answered, instead of closing the runtime under it.
  it("lets a shutdown that waits for sync finish a commit still being staged", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.all(app.notes);
    const tx = db.beginTransaction();
    tx.insert(app.notes, { text: "committed as the Db drained", done: false });
    const committed = tx.commit();
    const outcome = committed.wait({ tier: "global" }).then(
      () => "global",
      (error: unknown) => error,
    );
    // In the same turn as the commit, before the server answered its staged
    // insert.
    await db.shutdown({ waitForSync: true });
    // The server confirmed it: not "the thin runtime is closed".
    expect(await outcome).toBe("global");
  }, 60_000);

  it("fails a transaction its connection took with it, and nothing else", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const tx = db.beginTransaction();
    tx.insert(app.notes, { text: "staged", done: false });
    // The server has the transaction open.
    expect((await tx.all(app.notes)).map((row) => row.text)).toEqual(["staged"]);

    // A credential renewal takes a new connection, which ends the old one's
    // transactions on the server.
    reconnect(db);
    expect(() => tx.insert(app.notes, { text: "more", done: false })).toThrow(
      /lost with the connection/,
    );
    await expect(tx.commit().wait({ tier: "global" })).rejects.toThrow(/lost with the connection/);

    const next = await db.transaction((again) => {
      again.insert(app.notes, { text: "again", done: false });
    });
    await next.wait({ tier: "global" });
    expect((await db.all(app.notes)).map((row) => row.text)).toEqual(["again"]);
  }, 60_000);

  it("refuses reads, writes and transactions as another session", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.all(app.notes);
    const runtime = db.currentRuntime() as ThinRuntime;
    const session = JSON.stringify({ issuer: "urn:test", user_id: "someone-else" });
    const query = JSON.stringify({ table: "notes" });
    await expect(runtime.query(query, session)).rejects.toThrow(/not supported in thin mode/);
    expect(() => runtime.createSubscription(query, session)).toThrow(/not supported in thin mode/);
    expect(() => runtime.beginTransaction("mergeable", "tx-other" as never, session)).toThrow(
      /not supported in thin mode/,
    );
    const asOther = JSON.stringify({ session: JSON.parse(session), transaction_id: "tx-1" });
    for (const writeContext of [session, asOther]) {
      expect(() => runtime.insert("notes", {} as never, writeContext)).toThrow(
        /not supported in thin mode/,
      );
      expect(() =>
        runtime.delete("notes", "00000000-0000-7000-8000-000000000000", writeContext),
      ).toThrow(/not supported in thin mode/);
    }
    // Its own session is served.
    await db.insert(app.notes, { text: "mine", done: false }).wait({ tier: "global" });

    // A connection that does not know its author (a cookie session)
    // refuses any session named explicitly.
    const anonymous = new ThinRuntime((runtime as unknown as { schema: never }).schema);
    await expect(anonymous.query(query, session)).rejects.toThrow(/not supported in thin mode/);
    expect(() => anonymous.insert("notes", {} as never, session)).toThrow(
      /not supported in thin mode/,
    );
  }, 60_000);

  it("serves a cookie-session client's own session once it resolves", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    await db.all(app.notes);
    const schema = (db.currentRuntime() as unknown as { schema: never }).schema;
    // A cookie-session client knows no session when it connects.
    const runtime = new ThinRuntime(schema);
    const client = JazzClient.connectWithRuntime(runtime, { appId: server.appId, schema });
    const mine = { issuer: "urn:test", user_id: "cookie-user" } as Session;
    const other = JSON.stringify({ issuer: "urn:test", user_id: "someone-else" });
    const values = {} as never;
    expect(() => runtime.insert("notes", values, JSON.stringify(mine))).toThrow(
      /not supported in thin mode/,
    );
    // Its session resolves later; calls naming it are its own (and fail
    // only on these placeholder values).
    client.updateCookieSession(mine);
    expect(() => runtime.insert("notes", values, JSON.stringify(mine))).toThrow(/encoding error/);
    expect(() => runtime.insert("notes", values, other)).toThrow(/not supported in thin mode/);
    runtime.close();
  }, 60_000);

  it("streams a large value into a row", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const size = 200 * 1024;
    const expected = new Uint8Array(size).map((_, index) => index % 251);
    async function* chunks(): AsyncGenerator<Uint8Array> {
      for (let offset = 0; offset < size; offset += 50_000) {
        yield expected.subarray(offset, offset + 50_000);
      }
    }
    const written = await db.insertStreaming(app.files, { name: "blob", data: chunks() });
    await written.wait({ tier: "global" });
    const row = await db.one(app.files.where({ id: written.value.id }));
    expect(row?.name).toBe("blob");
    expect(row?.data).toEqual(expected);
  }, 60_000);

  it("streams a large value inside a transaction", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    const size = 150 * 1024;
    const expected = new Uint8Array(size).map((_, index) => index % 241);
    async function* chunks(): AsyncGenerator<Uint8Array> {
      for (let offset = 0; offset < size; offset += 40_000) {
        yield expected.subarray(offset, offset + 40_000);
      }
    }
    const tx = db.beginTransaction();
    const { id } = await tx.insertStreaming(app.files, {
      name: "in a transaction",
      data: chunks(),
    });
    expect(await db.all(app.files)).toEqual([]);
    await tx.commit().wait({ tier: "global" });
    expect((await db.one(app.files.where({ id })))?.data).toEqual(expected);

    const discarded = db.beginTransaction();
    await discarded.insertStreaming(app.files, { name: "discarded", data: chunks() });
    await discarded.rollback();
    expect((await db.all(app.files)).map((row) => row.name)).toEqual(["in a transaction"]);
  }, 60_000);

  it("fails the commit when a source throws mid-stream inside a transaction", async () => {
    const server = await startServer();
    const db = await thinDb(server);
    async function* failing(): AsyncGenerator<Uint8Array> {
      yield new Uint8Array(40_000).fill(7);
      throw new Error("source broke");
    }
    const tx = db.beginTransaction();
    tx.insert(app.files, { name: "sibling", data: new Uint8Array([1]) });
    await expect(
      tx.insertStreaming(app.files, { name: "broken", data: failing() }),
    ).rejects.toThrow("source broke");
    await expect(tx.commit().wait({ tier: "global" })).rejects.toThrow();
    expect(await db.all(app.files)).toEqual([]);
  }, 60_000);
});

/** Renew the credential with itself: a thin client reconnects for a new one. */
const THIN_OPS = [
  "schema",
  "subscribe",
  "unsubscribe",
  "query",
  "insert",
  "update",
  "upsert",
  "delete",
];

/** Every thin request any carrier sends from now on: its op, and whether
 * the server had said hello when it went out. */
function recordSentAhead(): { carrier: WebSocketCarrier; op: string; negotiated: boolean }[] {
  const sent: { carrier: WebSocketCarrier; op: string; negotiated: boolean }[] = [];
  const sendAhead = WebSocketCarrier.prototype.sendAhead;
  vi.spyOn(WebSocketCarrier.prototype, "sendAhead").mockImplementation(function (
    this: WebSocketCarrier,
    frames,
  ) {
    for (const frame of frames) {
      const reader = new PostcardReader(frame);
      if (reader.u64() !== 4) continue; // WireFrame::ThinRequest
      reader.u64(); // its id
      const op = Number(reader.u64());
      sent.push({
        carrier: this,
        op: THIN_OPS[op] ?? `op ${op}`,
        negotiated: this.hasNegotiated,
      });
    }
    return sendAhead.call(this, frames);
  });
  return sent;
}

function reconnect(db: Db): void {
  const runtime = db.currentRuntime();
  if (!(runtime instanceof ThinRuntime)) throw new Error("not a thin Db");
  runtime.updateAuth((runtime as unknown as { authJson: string }).authJson);
}

/** The names along an error's cause chain. */
function causes(error: unknown): string[] {
  const names: string[] = [];
  for (let at = error; at instanceof Error; at = at.cause) names.push(at.name);
  return names;
}

// A server that dies (SIGKILL, no shutdown of any kind) never takes the app's
// process with it: whatever was waiting on it ends with an error the app can
// catch, and nothing escapes from the socket's callbacks. An uncaught
// exception or unhandled rejection here fails the run.
describe("thin client when its server is killed", () => {
  const killedServerHost = fileURLToPath(
    new URL("./fixtures/killed-server-host.ts", import.meta.url),
  );
  // Where tsx (a dev dependency of the workspace root) resolves from.
  const packageRoot = fileURLToPath(new URL("../..", import.meta.url));

  it("ends each operation waiting on it, and a write waits to go out again", async () => {
    // tsx's loader only, so the server is this child itself and SIGKILL ends it.
    const host = spawn(process.execPath, ["--import", "tsx", killedServerHost], {
      cwd: packageRoot,
      stdio: ["ignore", "pipe", "inherit"],
    });
    // Also when the test times out, which skips its `finally`.
    onTestFinished(() => void host.kill("SIGKILL"));
    const exited = new Promise<NodeJS.Signals | null>((resolve) =>
      host.on("exit", (_code, signal) => resolve(signal)),
    );
    try {
      const [url, appId] = await new Promise<string[]>((resolve, reject) => {
        let out = "";
        host.stdout!.on("data", (chunk: Buffer) => {
          out += `${chunk}`;
          const line = out.split("\n").find((l) => /^http\S+ \S+$/.test(l.trim()));
          if (line) resolve(line.trim().split(" "));
        });
        host.on("error", reject);
        host.on("exit", () => reject(new Error("the server exited before it served")));
      });
      const db = await thinDb({ url: url!, appId: appId! });
      const notes = killedServerApp.notes;
      await db.insert(notes, { text: "before" }).wait({ tier: "global" });
      // A live query is open as the server dies.
      const unsubscribe = db.subscribe(notes, () => undefined);
      const lostTransaction = db.beginTransaction();
      lostTransaction.insert(notes, { text: "staged" });

      // Frozen first, so nothing sent from here on is answered.
      host.kill("SIGSTOP");
      const settled = <T>(promise: Promise<T>) =>
        promise.then(
          () => "resolved",
          (error: unknown) => error,
        );
      // Bounded, so an operation that never ends fails here, by name, rather
      // than as the test's timeout.
      const within = (outcome: Promise<unknown>, what: string) =>
        Promise.race([
          outcome,
          new Promise((resolve) => setTimeout(() => resolve(`${what} never ended`), 10_000)),
        ]);
      const read = settled(db.all(notes));
      const committing = db.beginTransaction();
      committing.insert(notes, { text: "committing" });
      const commit = settled(committing.commit().wait({ tier: "global" }));
      let writeSettled = false;
      const write = settled(db.insert(notes, { text: "unanswered" }).wait({ tier: "global" }));
      void write.then(() => (writeSettled = true));
      await new Promise((resolve) => setTimeout(resolve, 200));
      host.kill("SIGKILL");
      expect(await exited).toBe("SIGKILL");

      // What was sent and waits for an answer ends with the connection.
      expect(await within(read, "the read")).toBeInstanceOf(ThinConnectionLostError);
      expect(await within(commit, "the commit")).toBeInstanceOf(ThinConnectionLostError);
      // A transaction committed after the loss can't commit: the server
      // abandoned it with the connection it was begun on.
      await expect(
        Promise.resolve().then(() => lostTransaction.commit().wait({ tier: "global" })),
      ).rejects.toBeInstanceOf(ThinTransactionLostError);
      // A standalone write waits to go out again on the next connection (for
      // its resend window), until the app disconnects.
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(writeSettled).toBe(false);
      await db.disconnect();
      expect(await within(write, "the write")).toBeInstanceOf(ThinConnectionLostError);
      unsubscribe();
    } finally {
      host.kill("SIGKILL");
    }
  }, 60_000);
});
