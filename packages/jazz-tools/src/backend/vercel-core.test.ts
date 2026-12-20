import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { CORE_LAUNCHER } from "./vercel-store.js";

const addon = createRequire(import.meta.url).resolve("jazz-napi");

// The core a vercel() Sandbox runs: the start script's launcher, with the
// napi addon, serving the production core shell until SIGTERM drains it.
describe("vercel() core launcher", () => {
  const dirs: string[] = [];
  afterEach(() => {
    for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  it("serves a core until SIGTERM, then stops cleanly", async () => {
    const dataDir = mkdtempSync(join(tmpdir(), "jazz-vercel-core-"));
    dirs.push(dataDir);
    // Port 0: the core binds a free port and logs which.
    const options = {
      port: 0,
      dataDir,
      blobs: { kind: "sqlite" },
      trustedWorkload: {
        issuer: "https://oidc.vercel.com/team",
        audience: "https://vercel.com/team",
        subject: "owner:team:project:app:environment:production",
      },
    };
    const appId = "00000000-0000-4000-8000-000000000001";
    const child = spawn(
      process.execPath,
      ["-e", CORE_LAUNCHER, addon, appId, JSON.stringify(options)],
      { stdio: ["ignore", "ignore", "pipe"], env: { ...process.env, NODE_ENV: "production" } },
    );
    let stderr = "";
    child.stderr.on("data", (chunk) => (stderr += chunk));
    const exited = new Promise<number | null>((resolve) => child.on("exit", resolve));
    try {
      const deadline = Date.now() + 20_000;
      let port: string | undefined;
      for (;;) {
        port ??= /Listening on http:\/\/[^\s]+:(\d+)/.exec(stderr)?.[1];
        const ok =
          port !== undefined &&
          (await fetch(`http://127.0.0.1:${port}/health`)
            .then((response) => response.ok)
            .catch(() => false));
        if (ok) break;
        if (Date.now() > deadline || child.exitCode !== null) {
          throw new Error(`core never became healthy: ${stderr}`);
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      expect(existsSync(join(dataDir, "jazz.lock"))).toBe(true);
      child.kill("SIGTERM");
      expect(await exited).toBe(0);
    } finally {
      child.kill("SIGKILL");
    }
  }, 40_000);

  it("logs a memory warning naming the app and the core once it is over its threshold", async () => {
    const dataDir = mkdtempSync(join(tmpdir(), "jazz-vercel-core-"));
    dirs.push(dataDir);
    // A 0% threshold: any core is over it, so the first check warns.
    const options = {
      port: 0,
      dataDir,
      blobs: { kind: "sqlite" },
      memoryWarning: { core: "jazz-prj-test-production", thresholdPercent: 0 },
    };
    const appId = "00000000-0000-4000-8000-000000000002";
    const child = spawn(
      process.execPath,
      ["-e", CORE_LAUNCHER, addon, appId, JSON.stringify(options)],
      { stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, NODE_ENV: "production" } },
    );
    let log = "";
    child.stdout.on("data", (chunk) => (log += chunk));
    child.stderr.on("data", (chunk) => (log += chunk));
    const exited = new Promise<number | null>((resolve) => child.on("exit", resolve));
    try {
      const deadline = Date.now() + 20_000;
      while (!/memory warning/.test(log)) {
        if (Date.now() > deadline || child.exitCode !== null) {
          throw new Error(`core never warned: ${log}`);
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      expect(log).toMatch(
        new RegExp(`app ${appId} \\(core jazz-prj-test-production\\) is running low on memory`),
      );
      child.kill("SIGTERM");
      expect(await exited).toBe(0);
    } finally {
      child.kill("SIGKILL");
    }
  }, 40_000);
});
