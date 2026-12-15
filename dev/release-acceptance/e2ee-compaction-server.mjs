// The app's backend (createJazz on a SQLite store), driven over IPC by
// e2ee-compaction-mixed.mjs. Copied into the project of the jazz-tools
// version under test, like e2ee-compaction-client.mjs.
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import { acceptDeviceAccounts, createJazz, sqlite } from "jazz-tools/backend";
import { testApp } from "jazz-tools/testing";

let jazz;
let db;
let server;
let app;
const sockets = new Set();

const commands = {
  async start({ appFile, permissionsFile, store, port = 0 }) {
    app = testApp(await readFile(appFile, "utf8"));
    jazz = await createJazz({
      app,
      permissions: JSON.parse(await readFile(permissionsFile, "utf8")),
      store: sqlite({ path: store }),
      authenticate: acceptDeviceAccounts,
    }).ready();
    // The candidate reads through a backend client (it has no `jazz.db`);
    // a released backend before createClient still has `jazz.db`.
    db = typeof jazz.createClient === "function" ? (await jazz.createClient()).db : jazz.db;
    server = createServer((req, res) =>
      jazz.nodeHandler(req, res, () => {
        res.statusCode = 404;
        res.end();
      }),
    );
    // Upgraded sync sockets too, which `server.close` would wait on: a
    // restart drops them, as a real one does.
    server.on("connection", (socket) => {
      sockets.add(socket);
      socket.once("close", () => sockets.delete(socket));
    });
    await jazz.attach(server);
    await new Promise((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, "127.0.0.1", resolve);
    });
    const bound = server.address().port;
    return { serverUrl: `http://127.0.0.1:${bound}/jazz`, appId: jazz.appId, port: bound };
  },
  /** The room's live key deliveries, as a count per key version. */
  async deliveries({ room }) {
    const rows = await db.all(app.__e2ee_space_deliveries.where({ identifier: room }));
    const counts = {};
    for (const row of rows) counts[row.keyEpochId] = (counts[row.keyEpochId] ?? 0) + 1;
    return counts;
  },
  async stop() {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => server.close(resolve));
    await jazz.close();
  },
  async exit() {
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
