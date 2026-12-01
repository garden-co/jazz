import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { getEnginePath } from "@rivetkit/engine-cli";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { getAvailablePort } from "../../dev/test-helpers.js";

export function rivetTestRunner({ local = false } = {}) {
  if (!local && process.env.JAZZ_RIVET_TEST_ENDPOINT) {
    return {
      endpoint: process.env.JAZZ_RIVET_TEST_ENDPOINT,
      namespace: process.env.RIVET_NAMESPACE ?? "default",
      token: process.env.RIVET_TOKEN ?? "default",
      pool: process.env.RIVET_POOL ?? "jazz",
      secret: process.env.JAZZ_CORE_SECRET!,
    };
  }

  const config = {
    endpoint: "",
    namespace: "default",
    token: "default",
    pool: "jazz",
    secret: randomUUID(),
  };
  let cleanup: (() => Promise<void>) | undefined;
  beforeAll(async () => {
    const binary = getEnginePath();
    execFileSync("cargo", ["build", "--locked", "-p", "jazz-rivet"], { stdio: "inherit" });
    const { target_directory } = JSON.parse(
      execFileSync("cargo", ["metadata", "--format-version=1", "--no-deps"], { encoding: "utf8" }),
    );
    const runnerPath = join(target_directory, "debug", "jazz-rivet");
    // A port found free can be taken before the engine binds it. Only that
    // is retried, on fresh ports; any other failure is reported with the
    // engine's logs.
    const attempts = 3;
    for (let attempt = 1; ; attempt++) {
      const directory = await mkdtemp(join(tmpdir(), "jazz-rivet-"));
      const port = await freeEnginePort();
      config.endpoint = `http://127.0.0.1:${port}`;
      const runner = spawn(runnerPath, [], {
        cwd: directory,
        env: {
          NODE_ENV: "test",
          PATH: process.env.PATH,
          AWS_ACCESS_KEY_ID: "test-access-key",
          AWS_SECRET_ACCESS_KEY: "test-secret-key",
          RIVET_ENGINE_BINARY_PATH: binary,
          RIVET_RUN_ENGINE_PORT: String(port),
          RIVETKIT_STORAGE_PATH: directory,
          RIVET_POOL: config.pool,
          JAZZ_CORE_SECRET: config.secret,
        },
        stdio: "inherit",
      });
      const closed = once(runner, "close");
      const stop = async () => {
        runner.kill("SIGTERM");
        try {
          await closed;
        } finally {
          await rm(directory, { recursive: true, force: true });
        }
      };
      try {
        await Promise.race([
          closed.then(([code]) => {
            throw new Error(`jazz-rivet exited during startup (${code})`);
          }),
          vi.waitFor(
            async () => {
              const response = await fetch(`${config.endpoint}/actors/names?namespace=default`, {
                headers: { authorization: "Bearer default" },
              });
              expect((await response.json()).names).toHaveProperty("jazz");
            },
            { timeout: 60_000, interval: 250 },
          ),
        ]);
        cleanup = stop;
        return;
      } catch (error) {
        const logs = await engineLogs(directory);
        await stop();
        if (attempt < attempts && enginePortTaken(logs)) {
          console.warn(`the engine's ports from ${port} were taken; retrying on fresh ones`);
          continue;
        }
        throw new Error(`${(error as Error).message}; engine logs:\n${logs}`, { cause: error });
      }
    }
  }, 600_000);
  afterAll(async () => {
    await cleanup?.();
  }, 60_000);
  return config;
}

/**
 * The ports a local engine binds for `RIVET_RUN_ENGINE_PORT=port`: its guard,
 * its peer API (`port + 1`) and its metrics (`port + 10`), as
 * rivetkit-engine-process derives them.
 */
export function enginePorts(port: number): number[] | null {
  return port + 10 <= 65535 ? [port, port + 1, port + 10] : null;
}

function portFree(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const server = createServer();
    server.once("error", () => resolve(false));
    server.listen(port, "127.0.0.1", () => server.close(() => resolve(true)));
  });
}

/** A port whose engine ports are all free now. */
async function freeEnginePort(): Promise<number> {
  for (;;) {
    const port = await getAvailablePort();
    const ports = enginePorts(port);
    if (ports && (await portFree(ports[1]!)) && (await portFree(ports[2]!))) return port;
  }
}

/** The engine's stdout and stderr logs under a storage path. */
async function engineLogs(storage: string): Promise<string> {
  const dir = join(storage, ".rivetkit", "var", "logs", "rivet-engine");
  const files = (await readdir(dir).catch(() => [] as string[])).sort();
  if (!files.length) return `(none in ${dir})`;
  const logs = await Promise.all(
    files.map(async (file) => {
      const lines = (await readFile(join(dir, file), "utf8")).split("\n");
      return `== ${file}\n${lines.slice(-40).join("\n")}`;
    }),
  );
  return logs.join("\n");
}

/**
 * Whether the engine stopped because one of its ports was taken: it exits
 * with "Address in use" (Linux) or "Address already in use".
 */
export function enginePortTaken(logs: string): boolean {
  return /address (already )?in use/i.test(logs);
}
