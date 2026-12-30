import { randomUUID } from "node:crypto";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { afterEach, expect, it } from "vitest";
import { startLocalJazzServer } from "../dev/dev-server.js";
import { cleanUpTestApp, testApp } from "../testing/index.js";
import { createJazz, remote } from "./index.js";

// An update of a row this process has not loaded reads it from the server
// first. While the server says nothing, that is no answer about the row: the
// update fails with its own code and can be tried again. Once it answers, a
// row it does not send is refused as before.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

const app = testApp({ tables: { notes: { columns: { body: "string" } } } });
const permissions = {
  format: 1,
  tables: { notes: { read: "true", insert: "true", update: "true" } },
};

/** A TCP proxy to `target` that can stop passing anything on. */
async function pausable(target: string) {
  const { hostname, port } = new URL(target);
  const sockets = new Set<Socket>();
  let silent = false;
  const server = createServer((down) => {
    const up = connect(Number(port), hostname);
    for (const [from, to] of [
      [down, up],
      [up, down],
    ] as const) {
      sockets.add(from);
      if (silent) from.pause();
      from.on("data", (data) => to.write(data));
      from.on("close", () => (sockets.delete(from), to.destroy()));
      from.on("error", () => to.destroy());
      if (silent) from.pause();
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(async () => {
    for (const socket of sockets) socket.destroy();
    server.close();
  });
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    silence(on: boolean) {
      silent = on;
      for (const socket of sockets) {
        if (on) socket.pause();
        else socket.resume();
      }
    },
  };
}

it("tells an update the server has not answered from one it refused", async () => {
  const appId = randomUUID();
  const core = await startLocalJazzServer({ appId, inMemory: true });
  cleanups.push(() => core.stop());
  const network = await pausable(core.url);
  const open = async (url: string) => {
    const jazz = await createJazz({
      app,
      permissions,
      store: remote({ url, appId, secret: core.adminSecret }),
    }).ready();
    cleanups.push(() => jazz.close());
    const client = await jazz.createClient({ app, permissions });
    cleanups.push(() => client.close());
    return client.db;
  };
  const writer = await open(core.url);
  const note = await writer.insert(app.notes, { body: "draft" }).wait({ tier: "global" });
  const db = await open(network.url);
  await db.insert(app.notes, { body: "connected" }).wait({ tier: "global" });

  const failure = (id: string) =>
    db
      .update(app.notes, id, { body: "edited" })
      .wait({ tier: "global" })
      .then(
        () => undefined,
        (error: Error & { code?: string }) => ({ code: error.code, message: error.message }),
      );
  const missing = randomUUID();
  network.silence(true);
  const [existing, unknown] = await Promise.all([failure(note.id), failure(missing)]);
  expect(existing).toEqual({
    code: "row_not_loaded",
    message:
      "Update failed: the row in table notes isn't loaded on this device, and the server " +
      "hasn't answered yet. Nothing was saved, so it is safe to try again.",
  });
  // It says nothing about whether the row exists.
  expect(unknown).toEqual(existing);
  network.silence(false);

  expect(await writer.one(app.notes.where({ id: note.id }))).toMatchObject({ body: "draft" });
  expect(await failure(note.id)).toBeUndefined();
  expect(await failure(missing)).toEqual({
    code: "permission_denied",
    message: expect.stringMatching(/the row does not exist or the session may not read it/),
  });
}, 90_000);
