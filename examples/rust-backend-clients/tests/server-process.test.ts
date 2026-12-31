// What `startServer` does when a server doesn't come up, with small Node
// scripts in place of the Rust servers.
import { createServer, type Socket } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import { freePort, startServer } from "./server-process.ts";

const cleanups: Array<() => unknown> = [];
afterEach(async () => {
  vi.restoreAllMocks();
  while (cleanups.length) await cleanups.pop()!();
});

/** Listens as the Rust servers do, and reports a port in use as they do. */
const healthy = `
  const server = require("node:http").createServer((_, res) => res.end("ok"));
  server.once("error", (error) => {
    console.error(error.code === "EADDRINUSE" ? "Error: Os { kind: AddrInUse }" : error);
    process.exit(1);
  });
  server.listen(Number(process.env.PORT), "0.0.0.0");
`;

const start = (script: string, options?: Parameters<typeof startServer>[3]) =>
  startServer(
    process.execPath,
    ["-e", script],
    (port) => ({ ...process.env, PORT: String(port) }),
    options,
  );

/** A port something else is listening on, which never answers. */
async function takenPort(): Promise<number> {
  const sockets: Socket[] = [];
  const holder = createServer((socket) => sockets.push(socket));
  await new Promise<void>((resolve) => holder.listen(0, "0.0.0.0", resolve));
  cleanups.push(() => {
    for (const socket of sockets) socket.destroy();
    return new Promise((resolve) => holder.close(resolve));
  });
  return (holder.address() as { port: number }).port;
}

describe("startServer", () => {
  it("takes a new port, and says so, when the first one is in use", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const taken = await takenPort();
    const free = await freePort();
    const ports = [taken, free];
    const server = await start(healthy, { pickPort: async () => ports.shift()! });
    cleanups.push(server.stop);
    expect(server.url).toBe(`http://127.0.0.1:${free}`);
    expect(warn.mock.calls).toEqual([[expect.stringContaining(`port ${taken} was taken`)]]);
  });

  it("gives up when every port it tries is in use", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const taken = await takenPort();
    const pickPort = vi.fn(async () => taken);
    await expect(start(healthy, { pickPort })).rejects.toThrow(/ended with code 1:\n.*AddrInUse/s);
    expect(pickPort).toHaveBeenCalledTimes(3);
    expect(warn).toHaveBeenCalledTimes(2);
  });

  it("fails at once, with the output, when the server exits for another reason", async () => {
    const pickPort = vi.fn(freePort);
    await expect(
      start(`console.error("no such app"); process.exit(3)`, { pickPort }),
    ).rejects.toThrow(/ended with code 3:\nno such app/);
    expect(pickPort).toHaveBeenCalledTimes(1);
  });

  it("fails, with the output, when the server hangs", async () => {
    const pickPort = vi.fn(freePort);
    await expect(
      start(
        `process.on("SIGTERM", () => {}); console.log("opening"); setInterval(() => {}, 1000)`,
        { pickPort, timeoutMs: 2_000 },
      ),
    ).rejects.toThrow(/no answer from the server on .* after 2000 ms:\nopening/);
    expect(pickPort).toHaveBeenCalledTimes(1);
  });
});
