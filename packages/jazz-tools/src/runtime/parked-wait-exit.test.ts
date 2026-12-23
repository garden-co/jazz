import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";

const host = fileURLToPath(new URL("./fixtures/parked-wait-exit-host.ts", import.meta.url));
// Where tsx, a dev dependency, resolves from.
const packageRoot = fileURLToPath(new URL("../..", import.meta.url));

/** Runs the host in a child process until it exits on its own. */
function run(): Promise<{ code: number | null; signal: string | null; out: string; err: string }> {
  const child = spawn(process.execPath, ["--import", "tsx", host], {
    cwd: packageRoot,
    stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, RUST_BACKTRACE: "1" },
  });
  let out = "";
  let err = "";
  child.stdout.on("data", (chunk: Buffer) => (out += `${chunk}`));
  child.stderr.on("data", (chunk: Buffer) => (err += `${chunk}`));
  return new Promise((resolve, reject) => {
    child.on("error", reject);
    child.on("close", (code, signal) => resolve({ code, signal, out, err }));
  });
}

// jazz#6598: a write wait still parked when its database closes ends with
// the close, so nothing is left for the native binding's thread-local
// destructors to drop at exit, and dropping a database there cannot abort.
it("a process that shuts down with a parked global write wait exits cleanly", async () => {
  const result = await run();
  expect(result.err).not.toContain("Thread Local Storage");
  expect(result).toMatchObject({ code: 0, signal: null, out: "shutdown done\n" });
}, 60_000);
