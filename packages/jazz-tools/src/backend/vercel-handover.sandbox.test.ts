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
//
// Everything it creates is deleted at the end, whether it passed or not.
import { randomUUID } from "node:crypto";
import { afterAll, describe, expect, it } from "vitest";
import { GENERATION_TAG, LIVE_TAG, MOVED_FILE, generationName } from "./vercel-handover.js";
import { createJazz, vercel } from "./index.js";
import { app, permissions } from "./fixtures/vercel-store.js";
import {
  driveName,
  openVercelCore,
  type SandboxCommandResult,
  type SandboxSdk,
  type VercelCore,
} from "./vercel-store.js";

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
          const drive = await sdk.Drive.get({ name: driveName(name), ...credentials }).catch(
            () => null,
          );
          await drive?.delete?.().catch(() => {});
        }
      });
      let opened: VercelCore | undefined;
      try {
        opened = await openVercelCore({
          options: {
            namespace,
            region: "iad1",
            vcpus: 2,
            idleMs: 10 * 60_000,
            // Hands over at the keepalive's first tick (within 30 s).
            rotateAfterMs: 1,
            credentials,
            backendCredential: () => env.JAZZ_E2E_OIDC_TOKEN!,
            sdk,
          },
          openRemote: ({ url }) => ({ serverUrl: url, close: async () => {} }) as never,
          version: env.JAZZ_E2E_CORE_VERSION ?? "2.0.0-beta.6",
          env: { VERCEL_PROJECT_ID: credentials.projectId },
        });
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
        const old = await sdk.Sandbox.get({ name: base, resume: true, ...credentials });
        expect((await old.readFileToBuffer({ path: MOVED_FILE }))?.toString().trim()).toBe(
          successor,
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
        for (const name of [generationName(base, 2), generationName(base, 1), base]) {
          const sbx = await sdk.Sandbox.get({ name, ...credentials }).catch(() => null);
          await sbx?.stop().catch(() => {});
          await sbx?.delete?.().catch(() => {});
          for (let i = 0; i < 20; i++) {
            const drive = await sdk.Drive.get({ name: driveName(name), ...credentials }).catch(
              () => null,
            );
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
          region: "iad1",
          vcpus: 2,
          idleMs: 10 * 60_000,
          rotateAfterMs,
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
      // The instance that hands over (at its keepalive's first tick), and
      // another function instance that only follows.
      const rotating = await createJazz({ app, permissions, store: store(1) }).ready();
      const following = await createJazz({ app, permissions, store: store(0) }).ready();
      try {
        const acked: Array<{ at: number; id: string; by: string }> = [];
        const failures: string[] = [];
        let stop = false;
        const writer = async (jazz: typeof rotating, by: string) => {
          let n = 0;
          while (!stop) {
            try {
              const row = await jazz.db
                .insert(app.notes, { text: `${by}-${n++}` })
                .wait({ tier: "global" });
              acked.push({ at: Date.now(), id: row.id, by });
            } catch (error) {
              failures.push(`${new Date().toISOString()} ${by}: ${String(error)}`);
              await new Promise((r) => setTimeout(r, 200));
            }
          }
        };
        const writers = [
          writer(rotating, "a1"),
          writer(rotating, "a2"),
          writer(following, "b1"),
          writer(following, "b2"),
        ];
        const deadline = Date.now() + 6 * 60_000;
        let committedAt: number | undefined;
        for (;;) {
          const b = await sdk.Sandbox.get({ name: base, ...credentials });
          if (b.tags?.[LIVE_TAG] === generationName(base, 1)) {
            committedAt ??= Date.now();
            // Keep writing for a while after the commit.
            if (Date.now() - committedAt > 45_000) break;
          }
          if (Date.now() > deadline) throw new Error(`no handover committed:\n${lines.join("\n")}`);
          await new Promise((r) => setTimeout(r, 1_000));
        }
        stop = true;
        await Promise.all(writers);
        // Every acknowledged write reads back, from either instance.
        const rows = await following.db.all(app.notes, { tier: "remote" });
        const ids = new Set(rows.map((row: { id: string }) => row.id));
        const missing = acked.filter((a) => !ids.has(a.id));
        // Writes resumed after the commit on both instances.
        const after = (by: string) =>
          acked.filter((a) => a.by.startsWith(by) && a.at > committedAt! + 5_000);
        const sorted = acked.map((a) => a.at).sort((x, y) => x - y);
        let gap = 0;
        for (let i = 1; i < sorted.length; i++) gap = Math.max(gap, sorted[i]! - sorted[i - 1]!);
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
        await rotating.close().catch(() => {});
        await following.close().catch(() => {});
      }
    },
    15 * 60_000,
  );
});
