import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it, vi } from "vitest";
import { deploy, startLocalJazzServer, testApp, testPermissions } from "../testing/index.js";
import type { NativeRuntimeAdapter } from "../runtime/native-runtime/native-runtime-adapter.js";
import { createJazz, createJazzClient, memory } from "./index.js";
import { openJazzSession } from "./create-jazz-session.js";
import type { JazzRequestSession } from "./jazz-client-host.js";

const app = testApp({
  tables: {
    notes: { columns: { text: "string" } },
    posts: { columns: { text: "string" } },
  },
});
// Notes are read-only: their insert, update and delete are denied.
const permissionsFile = {
  format: 1,
  tables: {
    posts: { read: "true", insert: "true", update: "true", delete: "true" },
    notes: { read: "true" },
  },
};
const permissions = testPermissions(app, permissionsFile);

/** A Jazz that names the user in the `x-user` header, and a client of it. */
async function hostedJazz() {
  const jazz = await createJazz({
    app,
    permissions: permissionsFile,
    store: memory(),
    authenticate: (request) => {
      const userId = request.headers.get("x-user");
      return userId ? { userId, expiresAt: Math.floor(Date.now() / 1000) + 3600 } : null;
    },
  }).ready();
  const client = await createJazzClient({
    app,
    permissions: permissionsFile,
    jazz,
    driver: { type: "memory" },
  });
  return { jazz, client };
}

/** A user with a Jazz account, and the session `jazz.sessionFor` decides for their request. */
async function appUser(jazz: Awaited<ReturnType<typeof hostedJazz>>["jazz"], name: string) {
  const userId = `${name}-${randomUUID()}`;
  await jazz.createAccountFor(userId);
  const session = await jazz.sessionFor(
    new Request("http://app/action", { headers: { "x-user": userId } }),
  );
  if (!session) throw new Error(`no session for ${userId}`);
  return session;
}

/** What `$createdBy` records for a write stamped as `session`'s user. */
const authorOf = (session: JazzRequestSession) => ({
  account: session.account,
  identity: { subject: session.userId },
});

describe("Node shared backend session", () => {
  it("never opens a public client as the backend", async () => {
    const base = {
      appId: randomUUID(),
      serverUrl: "http://127.0.0.1:1",
      app,
      permissions,
      driver: { type: "memory" as const },
    };
    await expect(
      createJazzClient({ ...base, initial: { backendSecret: "secret" } } as never),
    ).rejects.toThrow('initial is "device" or left out');
    // The option check keeps webSocket's own hint.
    await expect(createJazzClient({ ...base, webSocket: class {} } as never)).rejects.toThrow(
      "Use credential instead of webSocket",
    );
    for (const key of ["backendSecret", "adminSecret"]) {
      await expect(createJazzClient({ ...base, [key]: "secret" } as never)).rejects.toThrow(
        `${key} is not a createJazzClient option`,
      );
    }
  });

  it("rejects invalid service admission before publishing a client", async () => {
    const appId = randomUUID();
    const server = await startLocalJazzServer({ appId, backendSecret: "expected-service-secret" });
    try {
      await expect(
        openJazzSession({
          appId,
          serverUrl: server.url,
          app,
          permissions,
          driver: { type: "memory" },
          initial: { backendSecret: "incorrect-service-secret" },
        }),
      ).rejects.toThrow("Backend admission failed (401)");
    } finally {
      await server.stop();
    }
  });

  it("a backend session with no main backend acts for no user", async () => {
    const appId = randomUUID();
    const backendSecret = "for-user-service-secret";
    const server = await startLocalJazzServer({ appId, backendSecret });
    try {
      const owner = await openJazzSession({
        appId,
        serverUrl: server.url,
        app,
        permissions,
        driver: { type: "memory" },
        initial: { backendSecret },
      });
      try {
        const client = owner.getSnapshot().client!;
        await expect(client.forUser("alice")).rejects.toThrow(
          /only on a client of a Jazz in this process .* or a trusted backend client/,
        );
        expect(() => client.withAttribution({} as JazzRequestSession)).toThrow(
          /only on a client of a Jazz in this process/,
        );
      } finally {
        await owner.close();
      }
    } finally {
      await server.stop();
    }
  });

  it("retains the memory node clock when retry reopens the backend's client", async () => {
    const appId = randomUUID();
    const backendSecret = "clock-service-secret";
    const server = await startLocalJazzServer({ appId, backendSecret });
    const owner = await openJazzSession({
      appId,
      serverUrl: server.url,
      app,
      permissions,
      driver: { type: "memory" },
      initial: { backendSecret },
    });
    try {
      const previous = owner.getSnapshot();
      // Native wall time cannot be frozen by JS timers. Seed a future native
      // clock to make lost high-water observable even after network round trips.
      const native = (client: typeof previous.client) =>
        (
          client!.db as unknown as { client: { getRuntime(): NativeRuntimeAdapter } }
        ).client.getRuntime();
      const floor = 1n << 62n;
      native(previous.client).seedForegroundTxTimeHighWater(floor);
      await owner.retry();
      const restored = owner.getSnapshot();
      expect(restored.status).toBe("ready");
      expect(restored.account).toBe(previous.account);
      expect(restored.client).not.toBe(previous.client);
      expect(native(restored.client).foregroundTxTimeHighWater()).toBeGreaterThanOrEqual(floor);
    } finally {
      await owner.close();
      await server.stop();
    }
  });

  it("preserves SYSTEM provenance, refuses becoming a guest, and isolates user scopes", async () => {
    const appId = randomUUID();
    const backendSecret = "session-service-secret";
    const adminSecret = "session-publication-secret";
    const server = await startLocalJazzServer({ appId, backendSecret, adminSecret });
    const { bundle } = await deploy({
      serverUrl: server.url,
      appId,
      adminSecret,
      app,
      permissions: permissionsFile,
    });
    const session = await openJazzSession({
      appId,
      serverUrl: server.url,
      app,
      permissions,
      bundle,
      driver: { type: "memory" },
      initial: { backendSecret },
    });
    try {
      // A public session has no way to become the backend after it opened.
      expect("becomeBackend" in session).toBe(false);
      const first = session.getSnapshot();
      expect(first.status).toBe("ready");
      expect(first.account?.id).toBe("00000000-0000-0000-0000-000000000000");
      expect(first.account?.identity.issuer).toBe("urn:jazz:system");
      expect(JSON.stringify(first.account)).not.toContain(backendSecret);
      const backend = first.client!;
      expect(backend.session?.user).toBe(first.account!.id);
      expect(backend.session?.identity).toEqual(first.account!.identity);
      const initial = await backend.db
        .insert(app.notes, { text: "service" })
        .wait({ tier: "global" });
      expect(
        await backend.db.one(app.notes.select("$createdBy").where({ id: initial.id })),
      ).toMatchObject({
        $createdBy: { account: backend.session?.user, identity: backend.session?.identity },
      });

      // Its core admits no guests: becoming one is refused, and the backend stays.
      await expect(session.createLocalFirst()).rejects.toThrow("not supported");
      expect(session.getSnapshot().client).toBe(backend);
      expect(session.getSnapshot().account?.identity.issuer).toBe("urn:jazz:system");
    } finally {
      await session.close();
      await server.stop();
    }
  }, 30_000);
  it("a client of a Jazz isolates the scopes it acts for users in", async () => {
    const { jazz, client } = await hostedJazz();
    try {
      const user = await appUser(jazz, "user");
      const scoped = await client.forUser(user);
      // The user's own permissions: notes are read-only for them.
      await expect(async () => {
        await scoped.insert(app.notes, { text: "denied scoped user" }).wait({ tier: "global" });
      }).rejects.toThrow(/permission|denied|policy/i);
      const other = await appUser(jazz, "other");
      const otherScope = await client.forUser(other);
      const rows = await Promise.all([
        scoped.insert(app.posts, { text: "first scope" }).wait({ tier: "global" }),
        otherScope.insert(app.posts, { text: "second scope" }).wait({ tier: "global" }),
      ]);
      for (const [index, expected] of [user, other].entries()) {
        expect(
          await client.db.one(app.posts.select("$createdBy").where({ id: rows[index]!.id })),
        ).toMatchObject({ $createdBy: authorOf(expected) });
      }
      // Attributed: the backend's authority, the user's name on the write.
      const attributed = client.withAttribution(user);
      const row = await attributed
        .insert(app.notes, { text: "attributed service" })
        .wait({ tier: "global" });
      expect(
        await client.db.one(app.notes.select("$createdBy").where({ id: row.id })),
      ).toMatchObject({ $createdBy: authorOf(user) });
      await client.close();
      expect(() => scoped.insert(app.notes, { text: "closed scope" })).toThrow(/closed|shut down/);
      // A closed client throws at the call, before any promise.
      expect(() => client.forUser(user)).toThrow(/closed|shut down/);
      expect(() => client.withAttribution(user)).toThrow(/closed|shut down/);
    } finally {
      await client.close();
      await jazz.close();
    }
  }, 30_000);
  it("reads inside attributed transactions with the attributed Db's backend authority", async () => {
    const { jazz, client } = await hostedJazz();
    try {
      const user = await appUser(jazz, "user");
      const note = await client.db.insert(app.notes, { text: "invite" }).wait({ tier: "global" });
      const attributed = client.withAttribution(user);

      const serializable = await attributed.serializableTransaction(async (tx) => {
        const read = await tx.one(app.notes.where({ id: note.id }));
        return { read, id: tx.insert(app.posts, { text: "serializable" }).id };
      });
      await serializable.wait();
      expect(serializable.value.read).toMatchObject({ text: "invite" });

      const mergeable = await attributed.transaction(async (tx) => {
        const read = await tx.one(app.notes.where({ id: note.id }));
        return { read, id: tx.insert(app.posts, { text: "mergeable" }).id };
      });
      await mergeable.wait({ tier: "global" });
      expect(mergeable.value.read).toMatchObject({ text: "invite" });

      // Users may not insert notes; the attributed transaction admits the
      // write as the backend while recording the user as its author.
      const admitted = await attributed.serializableTransaction(async (tx) => {
        await tx.one(app.notes.where({ id: note.id }));
        return tx.insert(app.notes, { text: "backend admitted" }).id;
      });
      await admitted.wait();
      expect(
        await client.db.one(app.notes.select("$createdBy").where({ id: admitted.value })),
      ).toMatchObject({ $createdBy: authorOf(user) });

      await expect(
        attributed.serializableTransaction(async (tx) => {
          await tx.one(app.notes.where({ id: note.id }));
          tx.insert(app.posts, { text: "rolled back" });
          throw new Error("abort redeem");
        }),
      ).rejects.toThrow("abort redeem");
      expect(await client.db.all(app.posts.where({ text: "rolled back" }))).toEqual([]);

      for (const id of [serializable.value.id, mergeable.value.id]) {
        expect(await client.db.one(app.posts.select("$createdBy").where({ id }))).toMatchObject({
          $createdBy: authorOf(user),
        });
      }
    } finally {
      await client.close();
      await jazz.close();
    }
  }, 30_000);
  it("reconnects and syncs queued writes after a sync-server outage longer than ten seconds", async () => {
    const appId = randomUUID();
    const backendSecret = "outage-service-secret";
    const dataDir = await mkdtemp(join(tmpdir(), "jazz-outage-"));
    let server = await startLocalJazzServer({ appId, backendSecret, dataDir });
    const open = () =>
      openJazzSession({
        appId,
        serverUrl: server.url,
        app,
        permissions,
        driver: { type: "memory" },
        initial: { backendSecret },
      });
    const writer = await open();
    let observer: Awaited<ReturnType<typeof open>> | undefined;
    try {
      await deploy({
        serverUrl: server.url,
        appId,
        adminSecret: server.adminSecret,
        app,
        permissions: permissionsFile,
      });
      const db = writer.getSnapshot().client!.db;
      await db.insert(app.posts, { text: "before outage" }).wait({ tier: "global" });
      // A remote subscription opened before the outage keeps updating after it.
      const deliveries: string[][] = [];
      const subscriptionErrors: Error[] = [];
      const unsubscribe = db.subscribe(
        app.posts,
        {
          onUpdate: (rows) => deliveries.push(rows.map((row) => row.text).sort()),
          onError: (error) => subscriptionErrors.push(error),
        },
        { tier: "remote" },
      );
      await vi.waitFor(() => expect(deliveries.at(-1)).toEqual(["before outage"]));

      const port = server.port;
      await server.stop();
      const during = db.insert(app.posts, { text: "during outage" });
      await during.wait({ tier: "local" });
      const globalRead = db.all(app.posts, { tier: "remote" }).then(
        () => "resolved",
        (error: unknown) => error,
      );
      await new Promise((resolve) => setTimeout(resolve, 12_000));
      // The outage is reported to Global readers (a rejection, never an
      // uncaught error), while the session stays usable for local work.
      expect(await globalRead).toBeInstanceOf(Error);
      expect(writer.getSnapshot().status).toBe("ready");
      await db.insert(app.posts, { text: "late in outage" }).wait({ tier: "local" });

      server = await startLocalJazzServer({ appId, port, backendSecret, dataDir });
      // The client reconnects by itself within one capped backoff interval;
      // until then Global reads keep reporting the outage.
      await vi.waitFor(() => db.all(app.posts, { tier: "remote" }), {
        timeout: 15_000,
        interval: 250,
      });
      await db.insert(app.posts, { text: "after outage" }).wait({ tier: "global" });
      observer = await open();
      await vi.waitFor(
        async () => {
          const texts = (
            await observer!.getSnapshot().client!.db.all(app.posts, { tier: "remote" })
          )
            .map((row) => row.text)
            .sort();
          expect(texts).toEqual([
            "after outage",
            "before outage",
            "during outage",
            "late in outage",
          ]);
        },
        { timeout: 15_000, interval: 250 },
      );
      await observer
        .getSnapshot()
        .client!.db.insert(app.posts, { text: "from observer" })
        .wait({ tier: "global" });
      await vi.waitFor(
        () =>
          expect(deliveries.at(-1)).toEqual([
            "after outage",
            "before outage",
            "during outage",
            "from observer",
            "late in outage",
          ]),
        { timeout: 15_000, interval: 250 },
      );
      expect(subscriptionErrors).toEqual([]);
      unsubscribe();
    } finally {
      await observer?.close();
      await writer.close();
      await server.stop();
      await rm(dataDir, { recursive: true, force: true });
    }
  }, 60_000);
});
