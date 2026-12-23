import { once } from "node:events";
import { connect, createServer, type AddressInfo } from "node:net";
import { afterEach, expect, it } from "vitest";
import { startTestJazz, testApp, type TestJazz } from "./index.js";

const app = testApp({ tables: { todos: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { todos: { read: "true", insert: "true" } } };

const servers: TestJazz[] = [];
afterEach(async () => {
  await Promise.all(servers.splice(0).map((server) => server.stop()));
});

/** Whether another server could listen on `port` just now. */
async function takes(port: number): Promise<boolean> {
  const other = createServer();
  other.listen(port, "127.0.0.1");
  const taken = await once(other, "listening").then(
    () => true,
    () => false,
  );
  if (taken) await new Promise((resolve) => other.close(resolve));
  return taken;
}

it("keeps its ports through a redeploy, and drops the connections to them", async () => {
  const server = await startTestJazz({ app, permissions });
  servers.push(server);
  const alice = await server.as("alice");
  const ports = [server.url, alice.serverUrl].map((url) => Number(new URL(url).port));
  const sockets = ports.map((port) => connect(port, "127.0.0.1"));
  await Promise.all(sockets.map((socket) => once(socket, "connect")));
  const dropped = Promise.all(sockets.map((socket) => once(socket, "close")));

  let deploying = true;
  const redeployed = server.redeploy({ app, permissions }).finally(() => (deploying = false));
  let tries = 0;
  while (deploying) {
    for (const port of ports) expect(await takes(port)).toBe(false);
    tries++;
    // A refused listen fails without waiting for I/O, which the redeploy needs.
    await new Promise((resolve) => setImmediate(resolve));
  }
  await redeployed;
  await dropped;
  expect(tries).toBeGreaterThan(1);
  for (const port of ports)
    expect((await fetch(`http://127.0.0.1:${port}/not-jazz`)).status).toBe(404);

  await server.stop();
  for (const port of ports) expect(await takes(port)).toBe(true);
});

it("says so when its port is in use", async () => {
  const other = createServer();
  other.listen(0, "127.0.0.1");
  await once(other, "listening");
  try {
    const { port } = other.address() as AddressInfo;
    await expect(startTestJazz({ app, permissions, port })).rejects.toThrow("EADDRINUSE");
  } finally {
    await new Promise((resolve) => other.close(resolve));
  }
});
