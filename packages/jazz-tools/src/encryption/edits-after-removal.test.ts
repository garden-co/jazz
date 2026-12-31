import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { afterEach, expect, it } from "vitest";
import { memoryPrivateStore } from "./index.js";
import {
  cleanUpTestApp,
  memoryTestAccountStore,
  openEncryptedTestDevice,
  serveEncryptedTestApp,
  testApp,
} from "../testing/index.js";

const app = testApp({
  tables: {
    rooms: { columns: { name: "string" } },
    sealed: {
      columns: {
        roomId: "uuid",
        body: { type: "bytes", merge: "text" },
        title: { type: "bytes" },
      },
      relations: { room: { rel: "rooms", column: "roomId" } },
      encryption: {
        space: "roomId",
        scope: "rooms",
        columns: { body: "string", title: "string" },
      },
    },
  },
} as never) as any;
const member = (id: string) =>
  `exists __e2ee_members(scopeId = table_id('rooms'), identifier = ${id}, accountId = session.user)`;
const inRoom = member("this.roomId");
const permissions = {
  format: 1,
  tables: {
    rooms: {
      read: member("this.id"),
      insert: "$createdBy.account = session.user",
      update: "$createdBy.account = session.user",
    },
    sealed: { read: inRoom, insert: inRoom, update: inRoom },
  },
} as never;
const GLOBAL = { tier: "global" } as const;
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups), 60_000);

/**
 * A room with a creator and a member who both have a row, just after a third
 * person was removed: in a live query, or (`live: false`) read only once.
 */
async function afterRemoval({ live = true } = {}) {
  const host = await serveEncryptedTestApp({ app, permissions, storage: "sqlite" }, cleanups);
  const kept = {
    accounts: memoryTestAccountStore(),
    privateStore: memoryPrivateStore(),
    dataPath: `${await mkdtemp(`${tmpdir()}/e2ee-removal-`)}/device`,
  };
  const open = (options = {}) =>
    openEncryptedTestDevice(host, { app, permissions, ...options }, cleanups) as Promise<any>;
  const [creator, other, third] = [await open(kept), await open(), await open()];
  const { id: roomId } = await creator.db.insert(app.rooms, { name: "room" }).wait(GLOBAL);
  const space = { table: "rooms", id: roomId };
  for (const { account } of [other, third]) {
    await creator.db.encryption.members.add(space, account).wait(GLOBAL);
    await creator.db.encryption.keys.deliver();
  }
  const { id } = await creator.db
    .insert(app.sealed, { roomId, body: "S", title: "t" })
    .wait(GLOBAL);
  for (const { db } of [creator, other]) {
    if (!live) {
      expect(await db.one(app.sealed.where({ id }), { tier: "remote" })).toMatchObject({
        body: "S",
      });
      continue;
    }
    await new Promise<void>((shown) => {
      db.subscribe(
        app.sealed.where({ roomId }),
        (rows: any[]) => rows.some((row) => row.id === id && row.body === "S") && shown(),
        { tier: "local-first" },
      );
    });
  }
  await creator.db.encryption.members.remove(space, third.account);
  /** "saved", or the code it was refused with. */
  const save = async ({ db }: any, row: object): Promise<string> => {
    try {
      await (await db.update(app.sealed, id, row)).wait(GLOBAL);
      return "saved";
    } catch (error: any) {
      return String(error.code ?? error.message);
    }
  };
  /** Tries every 100 ms for up to `ms`, and says how the last try ended. */
  const keepSaving = async (device: any, row: object, ms: number) => {
    const until = performance.now() + ms;
    for (;;) {
      const end = await save(device, row);
      if (end === "saved" || performance.now() > until) return end;
      await new Promise((r) => setTimeout(r, 100));
    }
  };
  return { creator, other, space, save, keepSaving };
}

it("saves edits of existing encrypted values after a member is removed", async () => {
  const { creator, other, save } = await afterRemoval();
  // The first can still go out before the device has heard of the removal.
  const ends = [
    await save(creator, { body: "S a." }),
    await save(creator, { body: "S a. b." }),
    await save(creator, { title: "u" }),
    await save(other, { title: "v" }),
  ];
  expect(ends).toEqual(["saved", "saved", "saved", "saved"]);
}, 60_000);

it("saves edits of values read only once, without a live query", async () => {
  const { creator, other, save } = await afterRemoval({ live: false });
  const ends = [
    await save(creator, { body: "S a." }),
    await save(creator, { body: "S a. b." }),
    await save(creator, { title: "u" }),
    await save(other, { title: "v" }),
  ];
  expect(ends).toEqual(["saved", "saved", "saved", "saved"]);
}, 60_000);

it("saves them after the creator rotates the key", async () => {
  const { creator, other, space, save, keepSaving } = await afterRemoval();
  await save(creator, { body: "S a." });
  await creator.db.encryption.keys.rotate(space);
  expect(await keepSaving(creator, { title: "u" }, 5_000)).toBe("saved");
  expect(await keepSaving(other, { title: "v" }, 5_000)).toBe("saved");
}, 60_000);
