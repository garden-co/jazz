import { randomUUID } from "node:crypto";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { startLocalJazzServer } from "../dev/dev-server.js";
import type { MutationErrorEvent } from "../runtime/client.js";
import type { Db } from "../runtime/db.js";
import { testApp } from "../testing/index.js";
import { createJazz, remote } from "./index.js";

// A backend writes for its users with `client.forUser(...)`. An update the
// user's permissions refuse is reported in one form, whether the backend
// decides it or the server does, and whether or not the backend holds the
// row. An update they allow goes through even when the backend can't tell.

const app = testApp({
  tables: {
    notes: { columns: { body: "string", copies: "int?" } },
    drafts: { columns: { copy: "string", body: "string", owner: "uuid" }, branchBy: ["copy"] },
    pages: { columns: { copy: "string", body: "string" }, branchBy: ["copy"] },
    members: {
      columns: { note: "uuid", user: "uuid" },
      relations: { noteRow: { rel: "notes", column: "note" } },
    },
    teams: { columns: { name: "string" } },
    tasks: {
      columns: { body: "string", team: "uuid" },
      relations: { teamRow: { rel: "teams", column: "team" } },
    },
    teammates: {
      columns: { team: "uuid", user: "uuid" },
      relations: { teamRow: { rel: "teams", column: "team" } },
    },
  },
});
const teammate = "exists teammates(team = this.team, user = session.user)";
const member = "exists members(note = this.id, user = session.user)";
const permissions = {
  format: 1,
  tables: {
    notes: { read: member, insert: "true", update: member, delete: member },
    pages: { read: "false", insert: "true", update: "false" },
    tasks: { read: teammate, insert: "true", update: teammate },
    drafts: { read: "owner = session.user", insert: "true", update: "owner = session.user" },
  },
};
const GLOBAL = { tier: "global" } as const;

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

/**
 * A server, and backends of it. Those opened with `link` reach it over a link
 * that `offline` cuts and `slow` delays, by so many ms each way.
 */
async function start() {
  const appId = randomUUID();
  const core = await startLocalJazzServer({ appId, inMemory: true });
  cleanups.push(() => core.stop());
  const open = async (url = core.url) => {
    const jazz = await createJazz({
      app,
      permissions,
      store: remote({ url, appId, secret: core.adminSecret }),
      authenticate: () => null,
    }).ready();
    cleanups.push(() => jazz.close());
    const client = await jazz.createClient();
    cleanups.push(() => client.close());
    return { jazz, client, db: client.db };
  };
  const link = async () => {
    let down = false;
    let delay = 0;
    const sockets = new Set<Socket>();
    const proxy = createServer((socket) => {
      if (down) return socket.destroy();
      const upstream = connect(Number(new URL(core.url).port), "127.0.0.1");
      for (const [from, to] of [
        [socket, upstream],
        [upstream, socket],
      ] as const) {
        sockets.add(from);
        from.on("error", () => to.destroy());
        from.on("close", () => (sockets.delete(from), to.destroy()));
        from.on("data", (data) => {
          if (delay) setTimeout(() => to.writable && to.write(data), delay);
          else to.write(data);
        });
      }
    });
    await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
    const set = (offline: boolean) => {
      down = offline;
      if (offline) for (const socket of sockets) socket.destroy();
    };
    cleanups.push(async () => {
      set(true);
      proxy.close();
    });
    return {
      url: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
      offline: set,
      slow: (ms: number) => void (delay = ms),
    };
  };
  return { open, link };
}

/** Everything an app can see of how `write` was refused, with `id` left out. */
async function refusal(write: () => { wait(options: typeof GLOBAL): Promise<unknown> }, id = "") {
  let thrown = "by the call";
  try {
    const handle = write();
    thrown = "by the wait";
    await handle.wait(GLOBAL);
  } catch (error) {
    const { constructor, name, message, ...own } = error as Error;
    const plain = message.replaceAll(id, "<id>").replace(/[0-9a-f]{32}/, "<tx>");
    return { thrown, class: constructor.name, name, message: plain, own };
  }
  return "accepted";
}

const REFUSED = {
  thrown: "by the wait",
  class: "Error",
  name: "Error",
  message: expect.stringContaining("read policy denied UPDATE on table"),
  own: { code: "permission_denied" },
};

describe("updates a backend makes for a user", () => {
  it("reports refused updates the same way", async () => {
    const { open } = await start();
    const { jazz, client, db } = await open();
    const owner = await jazz.createAccountFor("alice");
    await jazz.createAccountFor("bob");
    const other = (await open()).client;
    const note = await db.insert(app.notes, { body: "a" }).wait(GLOBAL);
    const draft = await db
      .insert(app.drafts, { copy: "main", body: "a", owner }, { branch: "main" })
      .wait(GLOBAL);

    // One backend wrote the rows, and the other has loaded nothing.
    const page = await db.insert(app.pages, { copy: "main", body: "a" }).wait(GLOBAL);
    const next = { branch: "next", base: "main" };
    await db.update(app.pages, page.id, { body: "b" }, next).wait(GLOBAL);
    for (const backend of [client, other]) {
      const bob = await backend.forUser({ userId: "bob", claims: {} });
      for (const id of [note.id, randomUUID()]) {
        expect(await refusal(() => bob.update(app.notes, id, { body: "b" }), id)).toEqual(REFUSED);
        expect(await refusal(() => bob.update(app.notes, id, {}), id)).toEqual(REFUSED);
        expect(await refusal(() => bob.restore(app.notes, id, { body: "b" }), id)).toMatchObject({
          thrown: "by the call",
          message: expect.stringContaining("row <id> is not loaded locally"),
          own: { code: "not_observed" },
        });
      }
      // On two branches, and the update names none.
      for (const id of [page.id, randomUUID()])
        expect(await refusal(() => bob.update(app.pages, id, { body: "c" }), id)).toEqual(REFUSED);
      for (const id of [draft.id, randomUUID()]) {
        const edit = { body: "b" };
        for (const view of [{ branch: "main" }, { branch: "next", base: "main" }]) {
          expect(await refusal(() => bob.update(app.drafts, id, edit, view), id)).toEqual(REFUSED);
        }
      }
    }
  }, 60_000);

  it("hands refusals nobody waits for to the user's own listener", async () => {
    const { open } = await start();
    const { jazz, client, db } = await open();
    await jazz.createAccountFor("bob");
    const note = await db.insert(app.notes, { body: "a" }).wait(GLOBAL);
    const bob = await client.forUser({ userId: "bob", claims: {} });
    const seen: MutationErrorEvent[] = [];
    const traced: MutationErrorEvent[] = [];
    bob.onMutationError((event) => seen.push(event));
    bob.onMutationError((event) => traced.push(event), { includeHandled: true });

    for (const id of [note.id, randomUUID()]) {
      for (const [write, verb] of [
        [() => bob.update(app.notes, id, { body: "b" }), "UPDATE"],
        [() => bob.delete(app.notes, id), "DELETE"],
      ] as const) {
        seen.length = traced.length = 0;
        write();
        await expect.poll(() => seen.length).toBe(1);
        const { transaction, ...event } = seen[0]!;
        expect(event).toEqual({
          code: "permission_denied",
          reason: "Write rejected by server authorization",
          detail: expect.stringContaining(verb),
          rows: [{ table: "notes", id }],
          handled: false,
        });
        expect(transaction).toMatchObject({
          kind: "mergeable",
          sealed: true,
          latestSettlement: { kind: "rejected", transactionId: transaction.transactionId },
        });
        await write()
          .wait(GLOBAL)
          .catch(() => undefined);
        await expect.poll(() => traced.map((event) => event.handled)).toEqual([false, true]);
        expect(seen).toHaveLength(1);
      }
    }
  }, 60_000);

  it("makes allowed updates in order when only the server can tell", async () => {
    const { open, link } = await start();
    const { url, offline } = await link();
    const { client, db } = await open(url);
    const elsewhere = await open();
    const user = await elsewhere.jazz.createAccountFor("bob");
    const bob = await client.forUser({ userId: "bob", claims: {} });
    const body = async (id: string) =>
      (await elsewhere.db.one(app.notes.where({ id }), { tier: "remote" }))?.body;

    // This backend holds the note, and never loaded that Bob is a member.
    const shared = async () => {
      const note = await db.insert(app.notes, { body: "a" }).wait(GLOBAL);
      await elsewhere.db.insert(app.members, { note: note.id, user }).wait(GLOBAL);
      return note.id;
    };
    const updates = (as: Db, id: string) =>
      ["b", "c", "d"].map((next) => as.update(app.notes, id, { body: next }));
    const settled = (writes: ReturnType<typeof updates>) =>
      Promise.all(writes.map((write) => write.wait(GLOBAL)));

    const online = await shared();
    await settled(updates(bob, online));
    expect(await body(online)).toBe("d");

    // With the server out of reach, they are stored, and sent later.
    const later = await shared();
    offline(true);
    const stored = updates(bob, later);
    await Promise.all(stored.map((write) => write.wait({ tier: "local" })));
    expect(await body(later)).toBe("a");
    offline(false);
    await settled(stored);
    expect(await body(later)).toBe("d");
  }, 60_000);

  it("asks the server about many rows at once", async () => {
    const { open, link } = await start();
    const { url, slow } = await link();
    const { client, db } = await open(url);
    const elsewhere = await open();
    const user = await elsewhere.jazz.createAccountFor("bob");
    const bob = await client.forUser({ userId: "bob", claims: {} });
    const ids: string[] = [];
    // This backend holds half of the notes, and knows no membership.
    for (let i = 0; i < 20; i++) {
      const by = i % 2 ? db : elsewhere.db;
      ids.push((await by.insert(app.notes, { body: "a" }).wait(GLOBAL)).id);
      await elsewhere.db.insert(app.members, { note: ids[i]!, user }).wait(GLOBAL);
    }
    slow(100);
    const started = performance.now();
    await Promise.all(ids.map((id) => bob.update(app.notes, id, { body: "b" }).wait(GLOBAL)));
    // One round trip after another would take at least 4 seconds.
    expect(performance.now() - started).toBeLessThan(2_000);
    const notes = await elsewhere.db.all(app.notes, { tier: "remote" });
    expect(notes.map((note) => note.body)).toEqual(ids.map(() => "b"));
  }, 60_000);

  it("counts access given by a write made just before the update", async () => {
    const { open, link } = await start();
    const { url, slow } = await link();
    const { jazz, client, db } = await open(url);
    const elsewhere = await open();
    const user = await jazz.createAccountFor("bob");
    const bob = await client.forUser({ userId: "bob", claims: {} });
    slow(50);
    // This backend never loaded that Bob is on the team.
    const [team, otherTeam] = [randomUUID(), randomUUID()] as const;
    await elsewhere.db.insert(app.teammates, { team, user }).wait(GLOBAL);
    for (const by of [db, elsewhere.db]) {
      const task = await by.insert(app.tasks, { body: "a", team: otherTeam }).wait(GLOBAL);
      // The backend's own updates of missing rows each ask the server in
      // their turn, so it accepts the new team before the last one's turn.
      const missing = () => db.update(app.notes, randomUUID(), { body: "b" }).wait(GLOBAL);
      const refused = [missing()];
      const moved = db.update(app.tasks, task.id, { team });
      refused.push(missing(), missing(), missing());
      const update = bob.update(app.tasks, task.id, { body: "b" });
      expect((await Promise.allSettled(refused)).map((write) => write.status)).toEqual(
        refused.map(() => "rejected"),
      );
      await Promise.all([moved.wait(GLOBAL), update.wait(GLOBAL)]);
      const now = await elsewhere.db.one(app.tasks.where({ id: task.id }), { tier: "remote" });
      expect(now?.body).toBe("b");
    }
  }, 60_000);

  it("reports updates refused later, once access ended, in the same form", async () => {
    const { open } = await start();
    const { client } = await open();
    const elsewhere = await open();
    const user = await elsewhere.jazz.createAccountFor("bob");
    const note = await elsewhere.db.insert(app.notes, { body: "a" }).wait(GLOBAL);
    const membership = await elsewhere.db.insert(app.members, { note: note.id, user }).wait(GLOBAL);
    const bob = await client.forUser({ userId: "bob", claims: {} });
    expect((await bob.one(app.notes.where({ id: note.id })))?.body).toBe("a");
    await elsewhere.db.delete(app.members, membership.id).wait(GLOBAL);
    const seen: MutationErrorEvent[] = [];
    bob.onMutationError((event) => seen.push(event), { includeHandled: true });
    // Those behind the first are built on it.
    const writes = ["b", "c", "d"].map((body) => bob.update(app.notes, note.id, { body }));
    for (const write of writes) expect(await refusal(() => write, note.id)).toEqual(REFUSED);
    await expect.poll(() => seen.length).toBe(writes.length);
    const refused = { code: "permission_denied", reason: "Write rejected by server authorization" };
    for (const event of seen)
      expect(event).toMatchObject({
        ...refused,
        detail: expect.stringMatching(/^read policy denied UPDATE on table notes: /),
        rows: [{ table: "notes", id: note.id }],
        transaction: { latestSettlement: { kind: "rejected", ...refused } },
      });
  }, 60_000);

  it("keeps the reason of an allowed update built on another user's refused one", async () => {
    const { open } = await start();
    const { client } = await open();
    const elsewhere = await open();
    const add = async (userId: string, note: string) => {
      const user = await elsewhere.jazz.createAccountFor(userId);
      const row = await elsewhere.db.insert(app.members, { note, user }).wait(GLOBAL);
      return { membership: row.id, as: await client.forUser({ userId, claims: {} }) };
    };
    const note = await elsewhere.db.insert(app.notes, { body: "a" }).wait(GLOBAL);
    const [alice, bob] = [await add("alice", note.id), await add("bob", note.id)];
    for (const { as } of [alice, bob])
      expect((await as.one(app.notes.where({ id: note.id })))?.body).toBe("a");
    await elsewhere.db.delete(app.members, bob.membership).wait(GLOBAL);
    const writes = [bob, alice].map(({ as }) => as.update(app.notes, note.id, { body: "b" }));
    expect(await refusal(() => writes[0]!, note.id)).toEqual(REFUSED);
    expect(await refusal(() => writes[1]!, note.id)).toMatchObject({
      class: "PersistedWriteRejectedError",
      own: { code: "write_rejected" },
    });
  }, 60_000);
});
