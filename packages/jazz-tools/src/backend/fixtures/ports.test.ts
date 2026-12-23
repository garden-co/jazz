import { createServer, type AddressInfo, type Server } from "node:net";
import { afterEach, expect, it } from "vitest";
import { listenOnLoopback } from "./ports.js";

const servers: Server[] = [];
afterEach(async () => {
  for (const server of servers.splice(0)) {
    if (server.listening) await new Promise((resolve) => server.close(resolve));
  }
});

function server(): Server {
  const created = createServer();
  servers.push(created);
  return created;
}

it("rejects when another server has the port, instead of waiting forever", async () => {
  const other = server();
  await listenOnLoopback(other, 0);
  const { port } = other.address() as AddressInfo;
  await expect(listenOnLoopback(server(), port)).rejects.toMatchObject({ code: "EADDRINUSE" });
});

it("leaves no error listener behind once it listens", async () => {
  const listening = server();
  await listenOnLoopback(listening, 0);
  expect(listening.listening).toBe(true);
  expect(listening.listenerCount("error")).toBe(0);
});
