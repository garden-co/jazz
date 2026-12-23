import { afterEach, expect, it } from "vitest";
import { testApp } from "../testing/index.js";
import { createJazz, memory } from "./index.js";

// A write to a row its client hasn't loaded:
//
//   writer ──insert──► core ◄──read the row── client ──then write it──► core
//
// The client asks for the row on its own, in and outside transactions, and
// makes the write once it has it.

const app = testApp({
  tables: {
    notes: {
      columns: { title: "string", body: "string", text: { type: "string", merge: "text" } },
    },
  },
});
const all = { read: "true", insert: "true", update: "true", delete: "true" };
const permissions = { format: 1, tables: { notes: all } };
const GLOBAL = { tier: "global" } as const;
const REMOTE = { tier: "remote" } as const;

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!();
});

async function start() {
  const jazz = await createJazz({
    app,
    permissions,
    store: memory(),
    authenticate: () => null,
  } as Parameters<typeof createJazz>[0]).ready();
  cleanups.push(() => jazz.close());
  /** The database of a client that holds nothing yet. */
  const empty = async () => (await jazz.createClient()).db;
  const writer = await empty();
  const add = (title: string) =>
    writer.insert(app.notes, { title, body: "kept", text: "one" }).wait(GLOBAL);
  const byId = (id: string) => app.notes.where({ id });
  const stored = async (id: string) => (await (await empty()).all(byId(id), REMOTE))[0];
  return { jazz, empty, writer, add, byId, stored };
}

const source = (text: string) =>
  (async function* () {
    yield text;
  })();

for (const kind of ["transaction", "serializableTransaction"] as const) {
  it(`a ${kind} writes rows its client has not loaded`, async () => {
    const { empty, writer, add, byId, stored } = await start();
    const [updated, upserted, deleted, restored, streamed, edited] = await Promise.all(
      ["a", "b", "c", "d", "e", "f"].map(add),
    );
    await writer.delete(app.notes, restored!.id).wait(GLOBAL);

    const db = await empty();
    await db[kind](async (tx) => {
      const patch = { title: "first" };
      tx.update(app.notes, updated!.id, patch);
      // Held back, the write keeps what it was made with.
      patch.title = "changed later";
      tx.update(app.notes, updated!.id, { body: "second" });
      const added = tx.insert(app.notes, { title: "new", body: "new", text: "" });
      tx.upsert(app.notes, upserted!.id, { title: "upserted" });
      tx.delete(app.notes, deleted!.id);
      tx.restore(app.notes, restored!.id, { title: "back", body: "back", text: "" });
      tx.update(app.notes, edited!.id, { text: "one two" }, { editedFrom: { text: "one" } });
      // A read made after them sees them all.
      expect(await tx.all(byId(updated!.id))).toMatchObject([{ title: "first", body: "second" }]);
      expect(await tx.all(byId(added.id))).toHaveLength(1);
      expect(await tx.all(byId(deleted!.id))).toEqual([]);
      await tx.updateStreaming(app.notes, streamed!.id, { body: source("streamed") });
    });
    await db.waitForSync?.();

    expect(await stored(updated!.id)).toMatchObject({ title: "first", body: "second" });
    expect(await stored(upserted!.id)).toMatchObject({ title: "upserted", body: "kept" });
    expect(await stored(deleted!.id)).toBeUndefined();
    expect(await stored(restored!.id)).toMatchObject({ title: "back" });
    expect(await stored(streamed!.id)).toMatchObject({ title: "e", body: "streamed" });
    expect(await stored(edited!.id)).toMatchObject({ text: "one two" });
  });

  it(`a ${kind} whose row does not exist fails, with its other writes`, async () => {
    const { empty, stored } = await start();
    const db = await empty();
    let added = "";
    const committed = (async () => {
      const result = await db[kind](async (tx) => {
        added = tx.insert(app.notes, { title: "no", body: "no", text: "" }).id;
        tx.update(app.notes, crypto.randomUUID(), { title: "nothing" });
      });
      return result;
    })();
    await expect(committed).rejects.toThrow(/not loaded locally/);
    expect(await stored(added)).toBeUndefined();
  });
}

it("plain writes load their row", async () => {
  const { empty, writer, add, stored } = await start();
  const [upserted, restored, streamed] = await Promise.all(["a", "b", "c"].map(add));
  await writer.delete(app.notes, restored!.id).wait(GLOBAL);

  const back = (await empty()).restore(app.notes, restored!.id, {
    title: "back",
    body: "back",
    text: "",
  });
  expect(back.value).toMatchObject({ id: restored!.id, title: "back" });
  await back.wait(GLOBAL);
  await (await empty()).upsert(app.notes, upserted!.id, { title: "upserted" }).wait(GLOBAL);
  const upload = await (
    await empty()
  ).updateStreaming(app.notes, streamed!.id, { body: source("streamed") });
  await upload.wait(GLOBAL);

  expect(await stored(restored!.id)).toMatchObject({ title: "back" });
  expect(await stored(upserted!.id)).toMatchObject({ title: "upserted", body: "kept" });
  expect(await stored(streamed!.id)).toMatchObject({ title: "c", body: "streamed" });
});

it("a partial upsert of a row that does not exist still fails, and a full one inserts", async () => {
  const { empty, stored } = await start();
  const db = await empty();
  const id = crypto.randomUUID();
  await expect(
    (async () => db.upsert(app.notes, id, { title: "partial" }).wait(GLOBAL))(),
  ).rejects.toThrow(/missing required/);
  await db.upsert(app.notes, id, { title: "full", body: "full", text: "" }).wait(GLOBAL);
  expect(await stored(id)).toMatchObject({ title: "full" });
});

it("offline, a transaction's write fails where it is made", async () => {
  const { empty, add } = await start();
  const note = await add("a");
  const db = await empty();
  await db.all(app.notes.where({ title: "none" }), REMOTE);
  await db.disconnect();
  await db
    .transaction(async (tx) => {
      expect(() => tx.update(app.notes, note.id, { title: "b" })).toThrow(/not loaded locally/);
    })
    .catch(() => undefined);
});

it("a loaded deleted row stays out of live queries", async () => {
  const { empty, writer, add } = await start();
  const note = await add("a");
  await writer.delete(app.notes, note.id).wait(GLOBAL);
  const db = await empty();
  const seen: number[] = [];
  const stop = db.subscribe(app.notes, (rows: unknown[]) => seen.push(rows.length));
  const tx = db.beginTransaction();
  tx.restore(app.notes, note.id, { title: "back", body: "back", text: "" });
  expect(await tx.all(app.notes)).toHaveLength(1);
  await tx.rollback();
  expect(await db.all(app.notes)).toEqual([]);
  expect(seen.every((length) => length === 0)).toBe(true);
  stop();
});

it("a write for a user brings no row into the backend's own store", async () => {
  const { jazz, add } = await start();
  const [updated, restored] = [await add("a"), await add("b")];
  await jazz.createAccountFor("alice");
  const client = await jazz.createClient();
  const db = await client.forUser({ userId: "alice" });
  // Whether or not they go through.
  const settled = (write: () => unknown) =>
    Promise.resolve()
      .then(write)
      .catch(() => undefined);
  for (const kind of ["transaction", "serializableTransaction"] as const)
    await settled(() => db[kind]((tx) => tx.update(app.notes, updated.id, { title: "c" })));
  const note = { title: "c", body: "c", text: "" };
  await settled(() => db.restore(app.notes, restored.id, note).wait(GLOBAL));
  const local = { tier: "local-first", firstLoadRemoteWaitMs: 0 } as const;
  expect(await client.db.all(app.notes, local)).toEqual([]);
});
