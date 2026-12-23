import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";
import { app } from "../../tests/fixtures/encrypted/jazz.generated.js";
import permissions from "../../tests/fixtures/encrypted/jazz.permissions.json";
import { cleanUpTestApp, serveEncryptedTestApp } from "../testing/index.js";

// A bare Node script holds no timer or socket of its own while it awaits the
// encryption runtime: before its database opens, only the runtime's store
// wake can keep Node's event loop alive. It must while the runtime waits for
// the store to answer, or Node exits with code 13 ("unsettled top-level
// await") in the middle of `createJazzClient`; and it must not once the
// runtime is idle, or a script that never closes would never exit.

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(() => cleanUpTestApp(cleanups));

const host = fileURLToPath(new URL("./fixtures/store-wake-host.ts", import.meta.url));
// Where tsx, a dev dependency, resolves from.
const packageRoot = fileURLToPath(new URL("../..", import.meta.url));

/** Runs the host in a child process until it exits on its own. */
function run(...args: string[]): Promise<{ code: number | null; out: string; err: string }> {
  // tsx's loader only: its CLI would run the host under a parent process,
  // over an IPC channel that holds the loop itself.
  const child = spawn(process.execPath, ["--import", "tsx", host, ...args], {
    cwd: packageRoot,
    stdio: ["ignore", "pipe", "pipe"],
  });
  cleanups.push(async () => void child.kill("SIGKILL"));
  let out = "";
  let err = "";
  child.stdout.on("data", (chunk: Buffer) => (out += `${chunk}`));
  child.stderr.on("data", (chunk: Buffer) => (err += `${chunk}`));
  return new Promise((resolve, reject) => {
    child.on("error", reject);
    child.on("close", (code) => resolve({ code, out, err }));
  });
}

describe("the encryption runtime and Node's event loop", () => {
  it("keeps a bare script alive while its build waits for the store", async () => {
    const result = await run("build");
    expect(result.err).not.toContain("unsettled top-level await");
    expect(result).toMatchObject({ code: 0, out: "built\n" });
  }, 60_000);

  it("lets a bare script exit while it serves an idle runtime's store", async () => {
    // Exiting at all is the check: a held loop would run into the test timeout.
    await expect(run("idle")).resolves.toMatchObject({ code: 0, out: "serving\n" });
    await expect(run("built-idle")).resolves.toMatchObject({ code: 0, out: "built\n" });
  }, 60_000);

  it("keeps a bare script alive through createJazzClient on an encrypted app", async () => {
    const served = await serveEncryptedTestApp({ app, permissions, storage: "memory" }, cleanups);
    const result = await run("client", served.serverUrl, served.jazz.appId);
    expect(result.err).not.toContain("unsettled top-level await");
    expect(result).toMatchObject({ code: 0, out: "opened active\nclosed\n" });
  }, 60_000);
});
