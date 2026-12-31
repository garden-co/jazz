// Starts a server under test on a free port and waits until it is healthy.
import { spawn } from "node:child_process";
import { createServer } from "node:net";

export function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const probe = createServer();
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const { port } = probe.address() as { port: number };
      probe.close(() => resolve(port));
    });
  });
}

export interface RunningServer {
  url: string;
  stop(): Promise<void>;
}

const PORT_ATTEMPTS = 3;

/**
 * Runs `bin` with `env(port)` until `/health` answers. A server that exits
 * fails at once, and one that never answers after `timeoutMs`, both with its
 * output. Only a server that ended because its port was in use starts again,
 * on a new one: another process can take a port between `freePort` and the
 * server's own bind.
 */
export async function startServer(
  bin: string,
  args: string[],
  env: (port: number) => NodeJS.ProcessEnv,
  { timeoutMs = 30_000, pickPort = freePort } = {},
): Promise<RunningServer> {
  for (let attempt = 1; ; attempt++) {
    const port = await pickPort();
    const url = `http://127.0.0.1:${port}`;
    let output = "";
    let ended: string | undefined;
    const child = spawn(bin, args, { env: env(port), stdio: ["ignore", "pipe", "pipe"] });
    child.stdout.on("data", (chunk) => (output += chunk));
    child.stderr.on("data", (chunk) => (output += chunk));
    // "close" rather than "exit": by then all of its output has arrived.
    const closed = new Promise<void>((resolve) => {
      child.once("error", (error) => (output += error));
      child.once("close", (code, signal) => {
        ended = signal ?? `code ${code}`;
        resolve();
      });
    });
    const stop = async () => {
      child.kill("SIGTERM");
      await closed;
    };

    const deadline = Date.now() + timeoutMs;
    while (ended === undefined) {
      const left = deadline - Date.now();
      if (left <= 0) {
        // It may be too stuck to handle SIGTERM.
        child.kill("SIGKILL");
        await closed;
        throw new Error(`no answer from the server on ${url} after ${timeoutMs} ms:\n${output}`);
      }
      // Raced with the exit: whatever holds a taken port may never answer.
      const healthy = await Promise.race([
        closed.then(() => false),
        fetch(`${url}/health`, { signal: AbortSignal.timeout(left) }).then(
          (response) => response.ok,
          () => false,
        ),
      ]);
      if (healthy && ended === undefined) return { url, stop };
      await Promise.race([closed, new Promise((resolve) => setTimeout(resolve, 200))]);
    }

    // How Rust prints the error of a bind on a port in use.
    if (!output.includes("AddrInUse") || attempt === PORT_ATTEMPTS) {
      throw new Error(`the server on ${url} ended with ${ended}:\n${output}`);
    }
    console.warn(
      `port ${port} was taken before the server could use it (attempt ${attempt} of ${PORT_ATTEMPTS}); trying another`,
    );
  }
}
