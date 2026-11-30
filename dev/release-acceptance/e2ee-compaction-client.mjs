// One E2EE device, driven over IPC by e2ee-compaction-mixed.mjs. The runner
// copies this file into a project that installs the jazz-tools version under
// test, so the bare imports below load that version.
import { readFile } from "node:fs/promises";
import { memoryPrivateStore, unreadableRows } from "jazz-tools/backend";
import { memoryTestAccountStore, openEncryptedTestDevice, testApp } from "jazz-tools/testing";

const cleanups = [];
let app;
let device;
/** How `open` opened the device, to open it again on the same stored state. */
let opened;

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

async function closeSession() {
  while (cleanups.length)
    await cleanups
      .pop()()
      .catch(() => undefined);
}

const commands = {
  /**
   * With `dataPath`, the device keeps its state as an app's does across a
   * restart: its database on disk there, and its private and account
   * stores, which this process keeps, for `suspend` and `resume`.
   */
  async open({ serverUrl, appId, appFile, permissionsFile, key, dataPath }) {
    app = testApp(await readFile(appFile, "utf8"));
    const permissions = JSON.parse(await readFile(permissionsFile, "utf8"));
    const stored = dataPath
      ? { dataPath, privateStore: memoryPrivateStore(), accounts: memoryTestAccountStore() }
      : {};
    opened = { host: { serverUrl, jazz: { appId } }, config: { app, permissions, ...stored } };
    device = await openEncryptedTestDevice(
      opened.host,
      { ...opened.config, ...(key ? { key } : {}) },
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
  /** Stops the device, as when its app quits or loses the network, keeping its stored state. */
  async suspend() {
    await closeSession();
  },
  /** Starts the device again on its stored state: the same account and keys, nothing restored. */
  async resume() {
    if (!opened?.config.dataPath) throw new Error("resume needs a device opened with dataPath");
    device = await openEncryptedTestDevice(opened.host, opened.config, cleanups);
    return { account: device.account };
  },
  async close() {
    await closeSession();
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
