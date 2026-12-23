import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { afterEach, expect, it } from "vitest";
import {
  cleanUpTestApp,
  memoryTestAccountStore,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";
import { memoryPrivateStore } from "./index.js";

// End to end on Node. The first encrypted write a device makes after it
// opened (or reconnected) waits until the space's key is checked again: the
// engine refuses it as `key-pending`, code `not_observed`. An update of a row
// the replica does not hold has that code too, and only that one is a row the
// session cannot find.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

const app = testApp({
  tables: {
    rooms: {
      columns: { name: "string", topic: "bytes" },
      encryption: { space: "id", scope: "rooms", columns: { topic: "string" } },
    },
    messages: {
      columns: { roomId: "uuid", text: "bytes", label: "string?" },
      relations: { room: { rel: "rooms", column: "roomId" } },
      encryption: { space: "roomId", scope: "rooms", columns: { text: "string" } },
    },
  },
});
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
  },
};

const UNREADABLE = /the row does not exist or the session may not read it/;
const GLOBAL = { tier: "global" } as const;

/** A room with one message in it, and a way to open its device again. */
async function roomWithMessage() {
  const host = await serveEncryptedTestApp({ app, permissions, storage: "sqlite" }, cleanups);
  const stores = { accounts: memoryTestAccountStore(), privateStore: memoryPrivateStore() };
  const freshPath = async () => `${await mkdtemp(`${tmpdir()}/e2ee-update-`)}/device`;
  const dataPath = await freshPath();
  const open = (path = dataPath) =>
    openEncryptedTestDevice(host, { app, permissions, ...stores, dataPath: path }, cleanups);
  const stranger = () => openEncryptedTestDevice(host, { app, permissions }, cleanups);

  const first = await open();
  const room = await first.db.insert(app.rooms, { name: "band", topic: "plans" }).wait(GLOBAL);
  const message = await first.db
    .insert(app.messages, { roomId: room.id, text: "draft" })
    .wait(GLOBAL);
  const messages = app.messages.where({ roomId: room.id });
  await first.session.close();
  return { open, freshPath, stranger, room, message, messages };
}

it("updates an encrypted row it reads after reopening, in the order written", async () => {
  const { open, message, messages } = await roomWithMessage();

  // Every reopen checks the key again, whatever the device wrote before.
  for (const text of ["first edit", "second edit"]) {
    const { db, session } = await open();
    expect(await db.all(messages, { tier: "remote" })).toHaveLength(1);
    // Neither write waits for the other here: the first one's wait for the
    // key holds back the second.
    const [earlier, later] = [
      db.update(app.messages, message.id, { text: "overwritten" }),
      db.update(app.messages, message.id, { text }),
    ];
    await Promise.all([earlier.wait(GLOBAL), later.wait(GLOBAL)]);
    expect(await db.all(messages, { tier: "remote" })).toMatchObject([{ text }]);
    await session.close();
  }
}, 60_000);

it("waits for the key of a row it has to load first", async () => {
  const { open, freshPath, room } = await roomWithMessage();
  const { db } = await open(await freshPath());
  await db.update(app.rooms, room.id, { topic: "tour" }).wait(GLOBAL);
  expect(await db.all(app.rooms, { tier: "remote" })).toMatchObject([{ topic: "tour" }]);
}, 60_000);

it("still refuses a hidden row and a missing one alike", async () => {
  const { open, stranger, room } = await roomWithMessage();
  const refusal = async (db: Awaited<ReturnType<typeof open>>["db"], id: string) =>
    db
      .update(app.rooms, id, { topic: "mine" })
      .wait(GLOBAL)
      .then(
        () => undefined,
        (error: Error & { code?: string }) => ({ code: error.code, message: error.message }),
      );
  const { db } = await stranger();
  const hidden = await refusal(db, room.id);
  expect(hidden).toMatchObject({
    code: "permission_denied",
    message: expect.stringMatching(UNREADABLE),
  });
  expect(await refusal(db, randomUUID())).toEqual(hidden);

  const owner = await open();
  await expect(
    owner.db.update(app.messages, randomUUID(), { label: "none" }).wait(GLOBAL),
  ).rejects.toThrow(UNREADABLE);
  expect(await owner.db.all(app.rooms, { tier: "remote" })).toMatchObject([{ topic: "plans" }]);
}, 60_000);
