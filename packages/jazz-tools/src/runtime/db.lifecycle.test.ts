import { expect, it, vi } from "vitest";
import { testApp } from "../testing/test-app.js";
import { createDb } from "./default-create-db.js";
import type { Db } from "./db.js";
import { DbReplacedError } from "./db-replaced-error.js";
import { DbClosedError, GracefulShutdownSyncError } from "./graceful-shutdown-error.js";
import { localAccountConfig } from "./testing/account-fixtures.js";
import { startTestJazz } from "../testing/index.js";
import { AccountManager, type AccountHandle } from "../accounts/state.js";
import { createJazzSessionOwner } from "../session/state.js";

const app = testApp({ tables: { notes: { columns: { title: "string" } } } });

const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };

async function withDb(run: (db: Db) => Promise<void>): Promise<void> {
  const server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true } });
  let db: Db | undefined;
  try {
    db = await createDb(await localAccountConfig(server.appId, server.url));
    await run(db);
  } finally {
    await db?.shutdown().catch(() => undefined);
    await server.stop();
  }
}

it("a failed graceful shutdown leaves the Db open, and a later shutdown closes it for good", async () => {
  await withDb(async (db) => {
    await db.disconnect();
    await db.insert(app.notes, { title: "offline" }).wait({ tier: "local" });

    // An offline sign-out: the drain waits for an upload that can't happen.
    const draining = db.shutdown({ waitForSync: true });
    // Draining takes no new work, but the Db may still reconnect to upload.
    expect(() => db.insert(app.notes, { title: "while draining" })).toThrow(DbClosedError);
    expect(db.isUsable()).toBe(false);
    // Another graceful shutdown asked for meanwhile shares the drain.
    expect(db.shutdown({ waitForSync: true })).toBe(draining);
    db.abortGracefulShutdown();
    await expect(draining).rejects.toBeInstanceOf(GracefulShutdownSyncError);

    // The shutdown never started: the Db is open, as it was.
    expect(db.isUsable()).toBe(true);
    await db.insert(app.notes, { title: "after the failed sign-out" }).wait({ tier: "local" });
    await db.reconnect();
    await db.waitForSync({ timeoutMs: 10_000 });

    // Now the shutdown goes through, and closed is final.
    await db.shutdown({ waitForSync: true });
    expect(db.isUsable()).toBe(false);
    expect(() => db.insert(app.notes, { title: "after close" })).toThrow(
      "Cannot operate on a Db that is shutting down or closed: it is closed.",
    );
    await expect(db.all(app.notes)).rejects.toBeInstanceOf(DbClosedError);
    await expect(db.waitForSync()).rejects.toBeInstanceOf(DbClosedError);
    await expect(db.reconnect()).rejects.toThrow("Cannot reconnect a Db that is shutting down.");
    await expect(db.disconnect()).rejects.toThrow("Cannot disconnect a Db that is shutting down.");
    // Shutting a closed Db down again is the same, settled shutdown.
    await expect(db.shutdown({ waitForSync: true })).resolves.toBeUndefined();
  });
});

it("reports an operation during teardown as closing, and the shutdown it shares", async () => {
  await withDb(async (db) => {
    const shutdown = db.shutdown();
    expect(() => db.insert(app.notes, { title: "during teardown" })).toThrow(
      "Cannot operate on a Db that is shutting down or closed: it is closing.",
    );
    // Teardown started: a graceful shutdown asked for now can't drain any more.
    expect(db.shutdown({ waitForSync: true })).toBe(shutdown);
    db.abortGracefulShutdown();
    await expect(shutdown).resolves.toBeUndefined();
  });
});

it("a plain shutdown during a drain that fails still ends closed", async () => {
  await withDb(async (db) => {
    await db.disconnect();
    await db.insert(app.notes, { title: "offline" }).wait({ tier: "local" });
    let observed = 0;

    // An offline sign-out drains; a provider unmounts meanwhile.
    const signOut = db.shutdown({ waitForSync: true });
    db.onShutdown(() => observed++);
    // Registered during the drain, it waits for the teardown.
    expect(observed).toBe(0);
    const unmount = db.shutdown();
    // A second graceful shutdown still shares the drain itself.
    expect(db.shutdown({ waitForSync: true })).toBe(signOut);
    db.abortGracefulShutdown();

    await expect(signOut).rejects.toBeInstanceOf(GracefulShutdownSyncError);
    // The drain's failure didn't leave the Db open: the plain shutdown closed it.
    expect(db.isUsable()).toBe(false);
    await expect(unmount).resolves.toBeUndefined();
    expect(observed).toBe(1);
    expect(() => db.insert(app.notes, { title: "after close" })).toThrow(
      "Cannot operate on a Db that is shutting down or closed: it is closed.",
    );
    await expect(db.reconnect()).rejects.toThrow("Cannot reconnect a Db that is shutting down.");
  });
});

it("a listener registered during a drain that fails stays armed for the later teardown", async () => {
  await withDb(async (db) => {
    await db.disconnect();
    await db.insert(app.notes, { title: "offline" }).wait({ tier: "local" });
    let observed = 0;
    const signOut = db.shutdown({ waitForSync: true });
    db.onShutdown(() => observed++);
    db.abortGracefulShutdown();
    await expect(signOut).rejects.toBeInstanceOf(GracefulShutdownSyncError);
    expect(observed).toBe(0);
    expect(db.isUsable()).toBe(true);
    await db.shutdown();
    expect(observed).toBe(1);
  });
});

/** A live query opened with the page, which waits for the tab's worker until `admit`. */
function openWaitingQuery(db: Db) {
  let admit!: () => void;
  const admission = new Promise<void>((resolve) => (admit = resolve));
  const { connection } = db as unknown as {
    connection: { initialExplicitOfflineState: () => Promise<void> | null };
  };
  vi.spyOn(connection, "initialExplicitOfflineState").mockReturnValueOnce(admission);
  const seen: string[][] = [];
  const errors: Error[] = [];
  const unsubscribe = db.subscribe(
    app.notes,
    {
      onUpdate: (notes) => void seen.push(notes.map((note) => note.title).sort()),
      onError: (error) => void errors.push(error),
    },
    { tier: "local-first" },
  );
  return {
    seen,
    errors,
    unsubscribe,
    admit: async () => {
      admit();
      await new Promise((resolve) => setTimeout(resolve, 0));
    },
  };
}

it("a live query that becomes ready during a drain that fails still delivers", async () => {
  await withDb(async (db) => {
    await db.disconnect();
    await db.insert(app.notes, { title: "offline" }).wait({ tier: "local" });
    const query = openWaitingQuery(db);

    // A sign-in closes this client first; the worker answers meanwhile.
    const draining = db.shutdown({ waitForSync: true });
    await query.admit();
    db.abortGracefulShutdown();
    await expect(draining).rejects.toBeInstanceOf(GracefulShutdownSyncError);

    // The Db stays in use, and so does its query.
    await vi.waitFor(() => expect(query.seen.at(-1)).toEqual(["offline"]));
    await db.insert(app.notes, { title: "later" }).wait({ tier: "local" });
    await vi.waitFor(() => expect(query.seen.at(-1)).toEqual(["later", "offline"]));
    expect(query.errors).toEqual([]);
    query.unsubscribe();
  });
});

it("a live query that becomes ready after a shutdown went through stays silent", async () => {
  await withDb(async (db) => {
    await db.insert(app.notes, { title: "uploaded" }).wait({ tier: "global" });
    const query = openWaitingQuery(db);
    await db.shutdown({ waitForSync: true });
    await query.admit();
    expect(query.seen).toEqual([]);
  });
});

it("a live query that becomes ready during a drain ends with the shutdown that follows it", async () => {
  await withDb(async (db) => {
    await db.disconnect();
    await db.insert(app.notes, { title: "offline" }).wait({ tier: "local" });
    const query = openWaitingQuery(db);
    const draining = db.shutdown({ waitForSync: true });
    await query.admit();
    // The app closes the client anyway: the failed drain doesn't keep it open.
    const closing = db.shutdown();
    db.abortGracefulShutdown();
    await expect(draining).rejects.toBeInstanceOf(GracefulShutdownSyncError);
    await closing;
    const delivered = query.seen.length;
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(query.seen).toHaveLength(delivered);
  });
});

it.each([
  ["becomes ready while the sign-out waits for the server", true],
  ["is still waiting when the user has signed out", false],
] as const)(
  "a sign-out given up offline keeps the user's live query; the next one ends it, when it %s",
  async (_, readyDuringSignOut) => {
    const server = await startTestJazz({ app, permissions, coreOptions: { inMemory: true } });
    const account = { id: "user", identity: { issuer: "test", subject: "user" } } as AccountHandle;
    const session = await createJazzSessionOwner({
      accounts: new AccountManager({
        createLocalFirst: () => account,
        restoreLocalFirst: () => account,
        logout() {},
        loginWithBackend: async () => account,
        linkWithBackend: async () => account,
      }),
      initial: "local-first",
      openClient: async () => {
        const db = await createDb(await localAccountConfig(server.appId, server.url));
        return { db, shutdown: (options?: { waitForSync?: boolean }) => db.shutdown(options) };
      },
    });
    const { db } = session.getSnapshot().client!;
    const other = await createDb(await localAccountConfig(server.appId, server.url));
    try {
      await db.disconnect();
      await db.insert(app.notes, { title: "offline" }).wait({ tier: "local" });
      const query = openWaitingQuery(db);

      const leaving = session.logout();
      await vi.waitFor(() => expect(db.isUsable()).toBe(false));
      if (readyDuringSignOut) await query.admit();
      db.abortGracefulShutdown();
      await expect(leaving).rejects.toBeInstanceOf(GracefulShutdownSyncError);

      // No one signed out: the user, their Db and its query all stay.
      expect(session.getSnapshot()).toMatchObject({ status: "ready", account, client: { db } });
      if (readyDuringSignOut)
        await vi.waitFor(() => expect(query.seen.at(-1)).toEqual(["offline"]));
      expect(query.errors).toEqual([]);

      await db.reconnect();
      await session.logout();
      expect(session.getSnapshot().status).toBe("signed-out");
      expect(query.errors).toEqual([expect.any(DbReplacedError)]);

      // Signed out: neither a late start nor the server brings more rows.
      const delivered = query.seen.length;
      await query.admit();
      await other.insert(app.notes, { title: "after" }).wait({ tier: "global" });
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(query.seen).toHaveLength(delivered);
      if (!readyDuringSignOut) expect(delivered).toBe(0);
    } finally {
      await other.shutdown();
      await session.close();
      await server.stop();
    }
  },
);
