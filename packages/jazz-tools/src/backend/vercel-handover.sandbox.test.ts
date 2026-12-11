// A handover on real Vercel: the store's own code provisions a core (the
// published core of `JAZZ_E2E_CORE_VERSION`) in a real Sandbox with a real
// Drive, a writer in that Sandbox commits to the core's store throughout,
// and the store's keepalive hands the core over to a successor generation.
// The successor's core must serve the same app with every acknowledged
// commit, and the source must say where the core went.
//
// It needs a Vercel team and project and costs a few cents, so it runs only
// when asked:
//
//   JAZZ_E2E_VERCEL_TOKEN=…        a Vercel access token for the team
//   JAZZ_E2E_VERCEL_TEAM_ID=…      the team (id or slug)
//   JAZZ_E2E_VERCEL_PROJECT_ID=…   a project of that team (the Sandboxes go there)
//   JAZZ_E2E_OIDC_TOKEN=…          that project's OIDC token (`vercel env pull`)
//   JAZZ_E2E_CORE_VERSION=…        a published core version, e.g. 2.0.0-beta.6
//   JAZZ_E2E_CORE_TARBALL_URL=…    or the core build under test (every test then
//                                  runs it: this jazz-tools may pass the core
//                                  options a published core doesn't know)
//
// Everything it creates is deleted at the end, whether it passed or not.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { afterAll, describe, expect, it } from "vitest";
import {
  GENERATION_TAG,
  LIVE_TAG,
  MOVED_FILE,
  RETIRED_VERSION,
  generationName,
  movedFile,
} from "./vercel-handover.js";
import { createJazz, createJazzClient } from "./index.js";
import { vercel } from "../vercel/index.js";
import { app, permissions } from "./fixtures/vercel-store.js";
import {
  FORWARDER_VERSION_PREFIX,
  driveName,
  openVercelCore,
  type SandboxCommandResult,
  type SandboxSdk,
} from "./vercel-store.js";
import type { JazzCore } from "./core-provider.js";
import { bundleHandoverDriver } from "../../scripts/bundle-handover-driver.mjs";

/** The handover driver every core here starts: this source's, bundled as a build bundles it. */
let bundled: Promise<{ source: string; id: string }> | undefined;
const handoverDriver = () => (bundled ??= bundleHandoverDriver());

const env = process.env;
const enabled = !!(
  env.JAZZ_E2E_VERCEL_TOKEN &&
  env.JAZZ_E2E_VERCEL_TEAM_ID &&
  env.JAZZ_E2E_VERCEL_PROJECT_ID &&
  env.JAZZ_E2E_OIDC_TOKEN
);

/** Commits to the core's store from inside its Sandbox until the handover fences it. */
const WRITER = String.raw`
const fs = require("node:fs");
const { DatabaseSync } = require("node:sqlite");
const db = new DatabaseSync("/data/store/jazz.sqlite");
db.exec("PRAGMA busy_timeout = 10000; CREATE TABLE IF NOT EXISTS handover_e2e(seq INTEGER PRIMARY KEY, v BLOB)");
const insert = db.prepare("INSERT INTO handover_e2e(v) VALUES (randomblob(400))");
let acked = 0;
const wait = new Int32Array(new SharedArrayBuffer(4));
while (!fs.existsSync("/data/handover-fence")) {
  insert.run();
  acked++;
  if (acked % 100 === 0) fs.writeFileSync("/data/handover-e2e-acked", String(acked));
  Atomics.wait(wait, 0, 0, 2);
}
fs.writeFileSync("/data/handover-e2e-acked", String(acked));
db.close();
`;

/** Another function instance of the same app: writes through its own vercel() store. */
const FOLLOWER = String.raw`
import { createJazz, createJazzClient } from "jazz-tools/backend";
import { vercel } from "jazz-tools/vercel";
import { testApp } from "jazz-tools/testing";
const app = testApp({ tables: { notes: { columns: { text: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };
const sdk = await import("@vercel/sandbox");
const config = JSON.parse(process.env.FOLLOWER_CONFIG);
const jazz = await createJazz({
  app,
  permissions,
  store: vercel({
    namespace: config.namespace,
    blobs: "sqlite",
    region: "iad1",
    vcpus: 2,
    idleMs: 600000,
    rotateAfterMs: 0,
    ...(config.coreTarballUrl ? { coreTarballUrl: config.coreTarballUrl } : {}),
    credentials: config.credentials,
    backendCredential: () => config.oidc,
    sdk,
  }),
}).ready();
const client = await createJazzClient({ app, permissions, jazz, driver: { type: "memory" } });
let stop = false;
process.on("SIGTERM", () => { stop = true; });
const loop = async (by) => {
  let n = 0;
  while (!stop) {
    try {
      const row = await client.db.insert(app.notes, { text: by + "-" + n++ }).wait({ tier: "global" });
      console.log(JSON.stringify({ at: Date.now(), id: row.id, by }));
    } catch (error) {
      console.log(JSON.stringify({ at: Date.now(), by, failure: String(error) }));
      await new Promise((r) => setTimeout(r, 200));
    }
  }
};
await Promise.all([loop("b1"), loop("b2")]);
await client.close();
await jazz.close();
process.exit(0);
`;

/**
 * A deployment of an earlier jazz-tools version (installed in
 * `JAZZ_E2E_OLD_JAZZ_DIR`): it knows the core only by its first Sandbox.
 * Writes until SIGTERM, then reads every row back and reports.
 */
const OLD_DEPLOYMENT = String.raw`
import { createJazz } from "jazz-tools/backend";
import { vercel } from "jazz-tools/vercel";
import { testApp } from "jazz-tools/testing";
const app = testApp({ tables: { notes: { columns: { text: "string" } } } });
const permissions = { format: 1, tables: { notes: { read: "true", insert: "true" } } };
const sdk = await import("@vercel/sandbox");
const config = JSON.parse(process.env.OLD_CONFIG);
const jazz = await createJazz({
  app,
  permissions,
  store: vercel({
    namespace: config.namespace,
    region: "iad1",
    vcpus: 2,
    idleMs: 600000,
    credentials: config.credentials,
    backendCredential: () => config.oidc,
    sdk,
  }),
}).ready();
console.log(JSON.stringify({ ready: Date.now() }));
let stop = false;
// SIGTERM closes Jazz itself (graceful shutdown): the test stops it with SIGUSR2.
process.on("SIGUSR2", () => { stop = true; });
const acked = [];
let failures = 0;
const loop = async (by) => {
  let n = 0;
  while (!stop) {
    try {
      const row = await jazz.db.insert(app.notes, { text: by + "-" + n++ }).wait({ tier: "global" });
      acked.push({ at: Date.now(), id: row.id, by });
    } catch (error) {
      failures++;
      console.log(JSON.stringify({ failure: String(error).slice(0, 300), at: Date.now() }));
      await new Promise((r) => setTimeout(r, 500));
    }
  }
};
await Promise.all([loop("o1"), loop("o2")]);
const rows = await jazz.db.all(app.notes, { tier: "remote" });
const ids = new Set(rows.map((row) => row.id));
const summary = JSON.stringify({ done: true, acked, missing: acked.filter((a) => !ids.has(a.id)).length, failures });
// Flushed before exiting: the summary is larger than a pipe's buffer.
await new Promise((resolve) => process.stdout.write(summary + "\n", resolve));
await jazz.close();
process.exit(0);
`;

describe.skipIf(!enabled)("vercel() handover on real Vercel", () => {
  const credentials = {
    token: env.JAZZ_E2E_VERCEL_TOKEN!,
    teamId: env.JAZZ_E2E_VERCEL_TEAM_ID!,
    projectId: env.JAZZ_E2E_VERCEL_PROJECT_ID!,
  };
  const namespace = `handover-e2e-${randomUUID().slice(0, 8)}`;
  const cleanup: Array<() => Promise<unknown>> = [];
  afterAll(async () => {
    for (const step of cleanup.reverse()) await step().catch(() => {});
  }, 120_000);

  it(
    "hands a busy core over to a warm successor with every commit",
    async () => {
      const sdk = (await import("@vercel/sandbox")) as unknown as SandboxSdk & {
        Sandbox: { get(p: Record<string, unknown>): Promise<any> };
        Drive: { get(p: Record<string, unknown>): Promise<any> };
      };
      const phases: string[] = [];
      const info = console.info;
      const warn = console.warn;
      console.info = (...args: unknown[]) => {
        const line = args.map(String).join(" ");
        if (line.includes("hand")) phases.push(`${new Date().toISOString()} ${line}`);
        info(...args);
      };
      console.warn = (...args: unknown[]) => {
        const line = args.map(String).join(" ");
        if (line.includes("hand")) phases.push(`${new Date().toISOString()} ${line}`);
        warn(...args);
      };
      const base = `jazz-${credentials.projectId.toLowerCase().replace(/[^a-z0-9]+/g, "-")}-${namespace}`;
      const successor = generationName(base, 1);
      cleanup.push(async () => {
        for (const name of [generationName(base, 2), successor, base]) {
          const sbx = await sdk.Sandbox.get({ name, ...credentials }).catch(() => null);
          await sbx?.stop().catch(() => {});
          await sbx?.delete?.().catch(() => {});
          const drive = await sdk.Drive.get({
            name: driveName(name),
            ...credentials,
          }).catch(() => null);
          await drive?.delete?.().catch(() => {});
        }
      });
      let opened: JazzCore | undefined;
      try {
        opened = await openVercelCore({
          options: {
            namespace,
            blobs: "sqlite",
            region: "iad1",
            vcpus: 2,
            idleMs: 10 * 60_000,
            // Hands over at the keepalive's first tick (within 30 s).
            rotateAfterMs: 1,
            coreTarballUrl: env.JAZZ_E2E_CORE_TARBALL_URL,
            credentials,
            backendCredential: () => env.JAZZ_E2E_OIDC_TOKEN!,
            sdk,
          },
          openRemote: ({ url }) => ({ serverUrl: url, close: async () => {} }) as never,
          version: env.JAZZ_E2E_CORE_VERSION ?? "2.0.0-beta.6",
          env: { VERCEL_PROJECT_ID: credentials.projectId },
          handoverDriver: await handoverDriver(),
        });
        // Requests, as a busy app sends them: a handover starts from one.
        const opened_ = opened;
        const ticker = setInterval(() => {
          void opened_.handle("GET", "/health", [], new Uint8Array()).catch(() => {});
        }, 3_000);
        cleanup.push(async () => clearInterval(ticker));
        const source = await sdk.Sandbox.get({ name: base, ...credentials });
        const appId = (await source.readFileToBuffer({ path: "/data/app-id" }))!.toString().trim();
        await source.writeFiles([
          { path: "/tmp/handover-e2e-writer.js", content: Buffer.from(WRITER) },
        ]);
        await source.runCommand({
          cmd: "bash",
          args: ["-c", "exec node /tmp/handover-e2e-writer.js >>/data/handover-e2e.log 2>&1"],
          detached: true,
        });

        // The handover commits: the base names the successor.
        const deadline = Date.now() + 8 * 60_000;
        for (;;) {
          const b = await sdk.Sandbox.get({ name: base, ...credentials });
          if (b.tags?.[LIVE_TAG] === successor) break;
          if (Date.now() > deadline)
            throw new Error(`no handover committed:\n${phases.join("\n")}`);
          await new Promise((r) => setTimeout(r, 2_000));
        }
        // No further handover in this test.
        clearInterval(ticker);
        await opened.close();
        opened = undefined;
        expect((await sdk.Sandbox.get({ name: base, ...credentials })).tags?.[GENERATION_TAG]).toBe(
          "1",
        );

        // The successor serves the same app, with every acknowledged commit.
        const next = await sdk.Sandbox.get({ name: successor, ...credentials });
        expect((await next.readFileToBuffer({ path: "/data/app-id" }))!.toString().trim()).toBe(
          appId,
        );
        const health = await fetch(`${next.domain(1625)}/health`);
        expect(health.status).toBe(200);
        const counted = await next.runCommand({
          cmd: "node",
          args: [
            "-e",
            'const { DatabaseSync } = require("node:sqlite"); const db = new DatabaseSync("/data/store/jazz.sqlite", { readOnly: true }); console.log(db.prepare("SELECT count(*) AS n, coalesce(max(seq), 0) AS m FROM handover_e2e").get().n); console.log(db.prepare("PRAGMA quick_check").get().quick_check);',
          ],
        });
        const [rows, check] = (await (counted as SandboxCommandResult).stdout()).trim().split("\n");
        expect(check).toBe("ok");

        // The source: its core moved, and its writer's count of acknowledged commits.
        const old = await sdk.Sandbox.get({
          name: base,
          resume: true,
          ...credentials,
        });
        expect((await old.readFileToBuffer({ path: MOVED_FILE }))?.toString()).toBe(
          movedFile(successor, base),
        );
        // A core build that can forward is installed on the base as its
        // forwarder; a published core that can't (2.0.0-beta.6) never is,
        // and the base stays unstartable.
        expect((await old.readFileToBuffer({ path: "/data/version" }))?.toString().trim()).toBe(
          env.JAZZ_E2E_CORE_TARBALL_URL
            ? `${FORWARDER_VERSION_PREFIX}${env.JAZZ_E2E_CORE_VERSION ?? "2.0.0-beta.6"}`
            : RETIRED_VERSION,
        );
        const acked = Number(
          (await old.readFileToBuffer({ path: "/data/handover-e2e-acked" }))?.toString(),
        );
        expect(acked).toBeGreaterThan(100);
        expect(Number(rows)).toBe(acked);
        info(`handover e2e: ${acked} commits carried over\n${phases.join("\n")}`);
      } finally {
        console.info = info;
        console.warn = warn;
        await opened?.close().catch(() => {});
      }
    },
    15 * 60_000,
  );

  it(
    "keeps jazz clients writing and reading through a handover",
    async () => {
      const sdk = (await import("@vercel/sandbox")) as unknown as SandboxSdk & {
        Sandbox: { get(p: Record<string, unknown>): Promise<any> };
        Drive: { get(p: Record<string, unknown>): Promise<any> };
      };
      const ns = `handover-jazz-${randomUUID().slice(0, 8)}`;
      const base = `jazz-${credentials.projectId.toLowerCase().replace(/[^a-z0-9]+/g, "-")}-${ns}`;
      cleanup.push(async () => {
        for (const name of [
          ...Array.from({ length: 12 }, (_, i) => generationName(base, 12 - i)),
          base,
        ]) {
          const sbx = await sdk.Sandbox.get({ name, ...credentials }).catch(() => null);
          await sbx?.stop().catch(() => {});
          await sbx?.delete?.().catch(() => {});
          for (let i = 0; i < 20; i++) {
            const drive = await sdk.Drive.get({
              name: driveName(name),
              ...credentials,
            }).catch(() => null);
            if (
              !drive ||
              (await drive.delete?.().then(
                () => true,
                () => false,
              ))
            )
              break;
            await new Promise((r) => setTimeout(r, 3_000));
          }
        }
      });
      const store = (rotateAfterMs: number) =>
        vercel({
          namespace: ns,
          blobs: "sqlite",
          region: "iad1",
          vcpus: 2,
          idleMs: 10 * 60_000,
          rotateAfterMs,
          coreTarballUrl: env.JAZZ_E2E_CORE_TARBALL_URL,
          credentials,
          backendCredential: () => env.JAZZ_E2E_OIDC_TOKEN!,
          sdk,
        });
      const lines: string[] = [];
      const info = console.info;
      const warn = console.warn;
      const capture =
        (to: (...a: unknown[]) => void) =>
        (...args: unknown[]) => {
          lines.push(`${new Date().toISOString()} ${args.map(String).join(" ")}`);
          to(...args);
        };
      console.info = capture(info);
      console.warn = capture(warn);
      // As in a deployed function: vercel() runs the core in a Sandbox only on
      // a Vercel deployment.
      const before = { ...process.env };
      Object.assign(process.env, {
        VERCEL: "1",
        VERCEL_ENV: "preview",
        VERCEL_PROJECT_ID: credentials.projectId,
      });
      cleanup.push(async () => {
        for (const key of ["VERCEL", "VERCEL_ENV", "VERCEL_PROJECT_ID"]) {
          if (before[key] === undefined) delete process.env[key];
          else process.env[key] = before[key];
        }
      });
      // The instance that hands over (at its keepalive's first tick), and
      // another function instance that only follows.
      // (A process opens one vercel() store, so the other instance is a
      // process of its own, as it is on Vercel.)
      const rotating = await createJazz({
        app,
        permissions,
        store: store(1),
      }).ready();
      const rotatingClient = await createJazzClient({
        app,
        permissions,
        jazz: rotating,
        driver: { type: "memory" },
      });
      const follower = spawn(process.execPath, ["--input-type=module", "-e", FOLLOWER], {
        cwd: process.cwd(),
        env: {
          ...process.env,
          FOLLOWER_CONFIG: JSON.stringify({
            namespace: ns,
            coreTarballUrl: env.JAZZ_E2E_CORE_TARBALL_URL,
            credentials,
            oidc: env.JAZZ_E2E_OIDC_TOKEN,
          }),
        },
        stdio: ["ignore", "pipe", "inherit"],
      });
      let followerOut = "";
      follower.stdout!.on("data", (d) => (followerOut += d));
      const followerExited = new Promise((resolve) => follower.on("exit", resolve));
      cleanup.push(async () => follower.kill("SIGKILL"));
      try {
        const acked: Array<{ at: number; id: string; by: string }> = [];
        const failures: string[] = [];
        let stop = false;
        const writer = async (client: typeof rotatingClient, by: string) => {
          let n = 0;
          while (!stop) {
            try {
              const row = await client.db
                .insert(app.notes, { text: `${by}-${n++}` })
                .wait({ tier: "global" });
              acked.push({ at: Date.now(), id: row.id, by });
            } catch (error) {
              failures.push(`${new Date().toISOString()} ${by}: ${String(error)}`);
              await new Promise((r) => setTimeout(r, 200));
            }
          }
        };
        const writers = [writer(rotatingClient, "a1"), writer(rotatingClient, "a2")];
        const deadline = Date.now() + 6 * 60_000;
        let committedAt: number | undefined;
        for (;;) {
          const b = await sdk.Sandbox.get({ name: base, ...credentials });
          if (Number(b.tags?.[GENERATION_TAG] ?? 0) >= 2) {
            committedAt ??= Date.now();
            // Two handovers (it hands over every 30 s); keep writing a while after.
            if (Date.now() - committedAt > 45_000) break;
          }
          if (Date.now() > deadline) throw new Error(`no handover committed:\n${lines.join("\n")}`);
          await new Promise((r) => setTimeout(r, 1_000));
        }
        stop = true;
        follower.kill("SIGTERM");
        await Promise.all([...writers, followerExited]);
        for (const line of followerOut.split("\n")) {
          if (!line.startsWith("{")) continue;
          const entry = JSON.parse(line) as {
            at: number;
            id?: string;
            by: string;
            failure?: string;
          };
          if (entry.failure)
            failures.push(`${new Date(entry.at).toISOString()} ${entry.by}: ${entry.failure}`);
          else acked.push({ at: entry.at, id: entry.id!, by: entry.by });
        }
        // Every acknowledged write reads back, from either instance.
        const rows = await rotatingClient.db.all(app.notes, { tier: "remote" });
        const ids = new Set(rows.map((row: { id: string }) => row.id));
        const missing = acked.filter((a) => !ids.has(a.id));
        // Writes resumed after the commit on both instances.
        const after = (by: string) =>
          acked.filter((a) => a.by.startsWith(by) && a.at > committedAt! + 5_000);
        // The longest wait between one writer's acknowledged writes.
        let gap = 0;
        for (const by of new Set(acked.map((a) => a.by))) {
          const times = acked
            .filter((a) => a.by === by)
            .map((a) => a.at)
            .sort((x, y) => x - y);
          for (let i = 1; i < times.length; i++) gap = Math.max(gap, times[i]! - times[i - 1]!);
        }
        info(
          `handover jazz e2e: ${acked.length} writes acknowledged, ${missing.length} missing, longest gap ${gap} ms, ${failures.length} failures\n${failures.slice(0, 20).join("\n")}\n${lines.filter((l) => l.includes("jazz:")).join("\n")}`,
        );
        expect(missing).toEqual([]);
        expect(after("a").length).toBeGreaterThan(0);
        expect(after("b").length).toBeGreaterThan(0);
        expect(gap).toBeLessThan(15_000);
      } finally {
        console.info = info;
        console.warn = warn;
        await rotatingClient.close({ timeoutMs: 0 }).catch(() => {});
        await rotating.close().catch(() => {});
        follower.kill("SIGKILL");
      }
    },
    15 * 60_000,
  );

  it.skipIf(!env.JAZZ_E2E_CORE_TARBALL_URL || !env.JAZZ_E2E_OLD_JAZZ_DIR)(
    "keeps a deployment of an earlier version writing through handovers, through the first Sandbox",
    async () => {
      const sdk = (await import("@vercel/sandbox")) as unknown as SandboxSdk & {
        Sandbox: { get(p: Record<string, unknown>): Promise<any> };
        Drive: { get(p: Record<string, unknown>): Promise<any> };
      };
      const ns = `handover-old-${randomUUID().slice(0, 8)}`;
      const base = `jazz-${credentials.projectId.toLowerCase().replace(/[^a-z0-9]+/g, "-")}-${ns}`;
      const g1 = generationName(base, 1);
      cleanup.push(async () => {
        for (const name of [
          ...Array.from({ length: 4 }, (_, i) => generationName(base, 4 - i)),
          base,
        ]) {
          const sbx = await sdk.Sandbox.get({ name, ...credentials }).catch(() => null);
          await sbx?.stop().catch(() => {});
          await sbx?.delete?.().catch(() => {});
          for (let i = 0; i < 20; i++) {
            const drive = await sdk.Drive.get({
              name: driveName(name),
              ...credentials,
            }).catch(() => null);
            if (
              !drive ||
              (await drive.delete?.().then(
                () => true,
                () => false,
              ))
            )
              break;
            await new Promise((r) => setTimeout(r, 3_000));
          }
        }
      });
      const lines: string[] = [];
      const info = console.info;
      const warn = console.warn;
      const capture =
        (to: (...a: unknown[]) => void) =>
        (...args: unknown[]) => {
          lines.push(`${new Date().toISOString()} ${args.map(String).join(" ")}`);
          to(...args);
        };
      console.info = capture(info);
      console.warn = capture(warn);
      let current: JazzCore | undefined;
      const old = spawn(process.execPath, ["--input-type=module", "-e", OLD_DEPLOYMENT], {
        cwd: env.JAZZ_E2E_OLD_JAZZ_DIR,
        env: {
          ...process.env,
          VERCEL: "1",
          VERCEL_ENV: "preview",
          VERCEL_PROJECT_ID: credentials.projectId,
          OLD_CONFIG: JSON.stringify({
            namespace: ns,
            credentials,
            oidc: env.JAZZ_E2E_OIDC_TOKEN,
          }),
        },
        stdio: ["ignore", "pipe", "inherit"],
      });
      let out = "";
      old.stdout!.on("data", (d) => (out += d));
      const exited = new Promise((resolve) => old.on("exit", resolve));
      cleanup.push(async () => old.kill("SIGKILL"));
      try {
        // This version opens the core first (with this build's core), and
        // hands it over at its keepalive's first tick.
        current = await openVercelCore({
          options: {
            namespace: ns,
            blobs: "sqlite",
            region: "iad1",
            vcpus: 2,
            idleMs: 10 * 60_000,
            rotateAfterMs: 1,
            coreTarballUrl: env.JAZZ_E2E_CORE_TARBALL_URL,
            credentials,
            backendCredential: () => env.JAZZ_E2E_OIDC_TOKEN!,
            sdk,
          },
          openRemote: ({ url }) => ({ serverUrl: url, close: async () => {} }) as never,
          version: "2.0.0-beta.7-e2e",
          env: { VERCEL_PROJECT_ID: credentials.projectId },
          handoverDriver: await handoverDriver(),
        });
        // Requests, as a busy app sends them: a handover starts from one.
        const current_ = current;
        const ticker = setInterval(() => {
          void current_.handle("GET", "/health", [], new Uint8Array()).catch(() => {});
        }, 3_000);
        cleanup.push(async () => clearInterval(ticker));
        const until = async (what: string, check: () => Promise<boolean>, ms: number) => {
          const deadline = Date.now() + ms;
          while (!(await check())) {
            if (Date.now() > deadline)
              throw new Error(`timed out: ${what}\n${lines.join("\n")}\n${out}`);
            await new Promise((r) => setTimeout(r, 1_000));
          }
        };
        await until(
          "the earlier deployment to open",
          async () => out.includes('"ready"'),
          3 * 60_000,
        );
        await until(
          "the first handover",
          async () =>
            (await sdk.Sandbox.get({ name: base, ...credentials })).tags?.[LIVE_TAG] === g1,
          4 * 60_000,
        );
        const committedAt = Date.now();
        // Only the earlier deployment from here on: nothing of this version
        // keeps g1 awake or follows the handover for it.
        clearInterval(ticker);
        await current.close();
        current = undefined;
        await new Promise((r) => setTimeout(r, 30_000));
        // g1 stops (as when idle): the first Sandbox's forwarder must wake it.
        const stoppedAt = Date.now();
        await (await sdk.Sandbox.get({ name: g1, ...credentials })).stop();
        await new Promise((r) => setTimeout(r, 60_000));
        old.kill("SIGUSR2");
        await exited;
        const result = JSON.parse(out.split("\n").find((l) => l.includes('"done"'))!) as {
          acked: Array<{ at: number; id: string; by: string }>;
          missing: number;
          failures: number;
        };
        let gap = 0;
        for (const by of ["o1", "o2"]) {
          const times = result.acked.filter((a) => a.by === by).map((a) => a.at);
          for (let i = 1; i < times.length; i++) gap = Math.max(gap, times[i]! - times[i - 1]!);
        }
        const afterCommit = result.acked.filter((a) => a.at > committedAt + 10_000).length;
        const afterWake = result.acked.filter((a) => a.at > stoppedAt + 20_000).length;
        info(
          `${out
            .split("\n")
            .filter((l) => l.includes("failure"))
            .slice(0, 15)
            .join(
              "\n",
            )}\nhandover old-deployment e2e: ${result.acked.length} writes acknowledged, ${result.missing} missing, ${result.failures} failures, longest gap ${gap} ms, ${afterCommit} after the handover, ${afterWake} after g1 stopped\n${lines.filter((l) => l.includes("jazz:")).join("\n")}`,
        );
        expect(result.missing).toBe(0);
        expect(afterCommit).toBeGreaterThan(0);
        expect(afterWake).toBeGreaterThan(0);
        // The base forwards: it runs this build's core, which serves no store.
        const baseSbx = await sdk.Sandbox.get({ name: base, ...credentials });
        expect((await baseSbx.readFileToBuffer({ path: "/data/version" }))?.toString().trim()).toBe(
          "9999.0.0-forwarder-2.0.0-beta.7-e2e",
        );
      } finally {
        console.info = info;
        console.warn = warn;
        await current?.close().catch(() => {});
        old.kill("SIGKILL");
      }
    },
    15 * 60_000,
  );
});
