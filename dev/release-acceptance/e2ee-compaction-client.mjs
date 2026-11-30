// One E2EE device, driven over IPC by e2ee-compaction-mixed.mjs. The runner
// copies this file into a project that installs the jazz-tools version under
// test, so the bare imports below load that version.
import { readFile } from "node:fs/promises";
import { unreadableRows } from "jazz-tools/backend";
import { openEncryptedTestDevice, testApp } from "jazz-tools/testing";

const cleanups = [];
let app;
let device;

const space = (room) => ({ table: "rooms", id: room });

async function until(what, timeoutMs, probe) {
  const deadline = Date.now() + timeoutMs;
  let last;
  for (;;) {
    last = await probe();
    if (last.done) return last.value;
    if (Date.now() > deadline)
      throw new Error(`${what}: timed out; last saw ${JSON.stringify(last.value)}`);
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
}

const commands = {
  async open({ serverUrl, appId, appFile, permissionsFile, key }) {
    app = testApp(await readFile(appFile, "utf8"));
    const permissions = JSON.parse(await readFile(permissionsFile, "utf8"));
    device = await openEncryptedTestDevice(
      { serverUrl, jazz: { appId } },
      { app, permissions, ...(key ? { key } : {}) },
      cleanups,
    );
    const { version } = JSON.parse(
      await readFile(new URL(import.meta.resolve("jazz-tools/package.json")), "utf8"),
    );
    return { account: device.account, key: device.session.exportDeviceKey(), version };
  },
  async createRoom({ name }) {
    const room = await device.db.insert(app.rooms, { name }).wait({ tier: "global" });
    return room.id;
  },
  async addMember({ room, account }) {
    await device.db.encryption.members.add(app.rooms, room, account).wait({ tier: "global" });
  },
  async write({ room, text }) {
    await device.db.insert(app.messages, { roomId: room, text }).wait({ tier: "global" });
  },
  /** Polls until every text in `expect` reads, and no row of the room is unreadable. */
  read({ room, expect, timeoutMs = 30_000 }) {
    return until(`reading ${expect.join(", ")}`, timeoutMs, async () => {
      const rows = await device.db.all(app.messages.where({ roomId: room }), { tier: "remote" });
      const unreadable = unreadableRows(rows).length;
      const texts = rows
        .filter((row) => typeof row.text === "string")
        .map((row) => row.text)
        .sort();
      return {
        done: unreadable === 0 && expect.every((text) => texts.includes(text)),
        value: { texts, unreadable },
      };
    });
  },
  async rotate({ room }) {
    return device.db.encryption.keys.rotate(space(room));
  },
  async compact({ room }) {
    try {
      return { result: await device.db.encryption.keys.compact(space(room)) };
    } catch (error) {
      return { error: String(error?.message ?? error) };
    }
  },
  async close() {
    while (cleanups.length)
      await cleanups
        .pop()()
        .catch(() => undefined);
    setImmediate(() => process.exit(0));
  },
};

process.on("message", async ({ id, command, args }) => {
  try {
    process.send({ id, ok: true, value: await commands[command](args ?? {}) });
  } catch (error) {
    process.send({ id, ok: false, error: String(error?.stack ?? error) });
  }
});
process.send({ ready: true });
