// The core-driven handover on real Vercel (see vercel-handover-driver.ts):
// one function instance opens a core whose session is due, triggers its
// handover with one request, and is gone. The handover must still complete,
// driven from the source Sandbox alone, with every acknowledged commit.
//
// Needs what vercel-handover.sandbox.test.ts needs (it reads the same
// JAZZ_E2E_* variables), and runs only when they are set. Everything it
// creates is deleted at the end, whether it passed or not.
import { randomUUID } from "node:crypto";
import { afterAll, describe, expect, it } from "vitest";
import { LIVE_TAG, MOVED_FILE, generationName, movedFile } from "./vercel-handover.js";
import {
  driveName,
  openVercelCore,
  type SandboxCommandResult,
  type SandboxSdk,
} from "./vercel-store.js";
import { bundleHandoverDriver } from "../../scripts/bundle-handover-driver.mjs";

const env = process.env;
const enabled = !!(
  env.JAZZ_E2E_VERCEL_TOKEN &&
  env.JAZZ_E2E_VERCEL_TEAM_ID &&
  env.JAZZ_E2E_VERCEL_PROJECT_ID &&
  env.JAZZ_E2E_OIDC_TOKEN
);

/** Commits to the core's store from inside its Sandbox until the handover fences it (as in vercel-handover.sandbox.test.ts). */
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

/** The handover driver, bundled as a build bundles it. */
let bundled: Promise<{ source: string; id: string }> | undefined;
const handoverDriver = () => (bundled ??= bundleHandoverDriver());

describe.skipIf(!enabled)("vercel() handover driven from its source, on real Vercel", () => {
  const credentials = {
    token: env.JAZZ_E2E_VERCEL_TOKEN!,
    teamId: env.JAZZ_E2E_VERCEL_TEAM_ID!,
    projectId: env.JAZZ_E2E_VERCEL_PROJECT_ID!,
  };
  const cleanup: Array<() => Promise<unknown>> = [];
  afterAll(async () => {
    for (const step of cleanup.reverse()) await step().catch(() => {});
  }, 180_000);

  // With an access token (`credentials`), and as a deployment runs: no
  // `credentials`, only the function's OIDC token (VERCEL_OIDC_TOKEN), whose
  // team and project the driver must read from the token itself.
  for (const auth of ["credentials", "OIDC token only"] as const)
    it(
      `completes a handover whose functions were all gone right after they triggered it (${auth})`,
      async () => {
        const oidcOnly = auth === "OIDC token only";
        const previousOidc = process.env.VERCEL_OIDC_TOKEN;
        if (oidcOnly) process.env.VERCEL_OIDC_TOKEN = env.JAZZ_E2E_OIDC_TOKEN;
        cleanup.push(async () => {
          if (previousOidc === undefined) delete process.env.VERCEL_OIDC_TOKEN;
          else process.env.VERCEL_OIDC_TOKEN = previousOidc;
        });
        const sdk = (await import("@vercel/sandbox")) as unknown as SandboxSdk & {
          Sandbox: { get(p: Record<string, unknown>): Promise<any> };
          Drive: { get(p: Record<string, unknown>): Promise<any> };
        };
        const ns = `handover-frozen-${randomUUID().slice(0, 8)}`;
        const base = `jazz-${credentials.projectId.toLowerCase().replace(/[^a-z0-9]+/g, "-")}-${ns}`;
        const successor = generationName(base, 1);
        cleanup.push(async () => {
          for (const name of [generationName(base, 2), successor, base]) {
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
        // The only function instance: it opens the core, triggers the
        // handover (its session is due at once) and is gone.
        const opened = await openVercelCore({
          options: {
            namespace: ns,
            blobs: "sqlite",
            region: "iad1",
            vcpus: 2,
            // Shorter than the handover: only the driver keeps the source alive.
            idleMs: 2 * 60_000,
            rotateAfterMs: 1,
            coreTarballUrl: env.JAZZ_E2E_CORE_TARBALL_URL,
            ...(!oidcOnly && { credentials }),
            backendCredential: () => env.JAZZ_E2E_OIDC_TOKEN!,
            sdk,
          },
          openRemote: ({ url }) =>
            ({
              serverUrl: url,
              async handle() {
                const response = await fetch(`${url}/health`);
                return {
                  status: response.status,
                  headers: [],
                  body: new Uint8Array(),
                };
              },
              close: async () => {},
            }) as never,
          version: env.JAZZ_E2E_CORE_VERSION ?? "2.0.0-beta.6",
          env: { VERCEL_PROJECT_ID: credentials.projectId },
          handoverDriver: await handoverDriver(),
        });
        cleanup.push(() => opened.close());
        const source = await sdk.Sandbox.get({ name: base, ...credentials });
        const session = source.currentSession().startedAt.getTime();
        await source.writeFiles([
          { path: "/tmp/handover-e2e-writer.js", content: Buffer.from(WRITER) },
        ]);
        await source.runCommand({
          cmd: "bash",
          args: ["-c", "exec node /tmp/handover-e2e-writer.js >>/data/handover-e2e.log 2>&1"],
          detached: true,
        });
        // One request past the wake's cache triggers it.
        await new Promise((r) => setTimeout(r, 11_000));
        await opened.handle("GET", "/health", [], new Uint8Array());
        const stateFile = `/tmp/jazz-driver/state-${session}.json`;
        const until = async (what: string, ms: number, check: () => Promise<boolean>) => {
          const deadline = Date.now() + ms;
          while (!(await check())) {
            if (Date.now() > deadline) {
              const log = await (
                await sdk.Sandbox.get({
                  name: base,
                  resume: false,
                  ...credentials,
                })
              )
                .readFileToBuffer({ path: "/data/handover.log" })
                .catch(() => null);
              throw new Error(
                `${what} didn't happen in ${ms} ms; the source's handover log:\n${log?.toString() ?? "(none)"}`,
              );
            }
            await new Promise((r) => setTimeout(r, 2_000));
          }
        };
        await until(
          "the driver's start",
          60_000,
          async () => !!(await source.readFileToBuffer({ path: stateFile })),
        );
        // Every function instance is gone: no request, no keepalive, no token.
        await opened.close();

        await until("the commit", 10 * 60_000, async () => {
          const b = await sdk.Sandbox.get({
            name: base,
            resume: false,
            ...credentials,
          });
          return b.tags?.[LIVE_TAG] === successor;
        });
        const next = await sdk.Sandbox.get({ name: successor, ...credentials });
        const health = await fetch(`${next.domain(1625)}/health`);
        expect(health.status).toBe(200);
        const counted = await next.runCommand({
          cmd: "node",
          args: [
            "-e",
            'const { DatabaseSync } = require("node:sqlite"); const db = new DatabaseSync("/data/store/jazz.sqlite", { readOnly: true }); console.log(db.prepare("SELECT count(*) AS n FROM handover_e2e").get().n); console.log(db.prepare("PRAGMA quick_check").get().quick_check);',
          ],
        });
        const [rows, check] = (await (counted as SandboxCommandResult).stdout()).trim().split("\n");
        expect(check).toBe("ok");
        // The source's Drive (its Sandbox is stopped and retired): every
        // acknowledged commit carried over, and the driver's record of it.
        const old = await sdk.Sandbox.get({
          name: base,
          resume: true,
          ...credentials,
        });
        const acked = Number(
          (await old.readFileToBuffer({ path: "/data/handover-e2e-acked" }))?.toString(),
        );
        expect(acked).toBeGreaterThan(100);
        expect(Number(rows)).toBe(acked);
        expect((await old.readFileToBuffer({ path: MOVED_FILE }))?.toString()).toBe(
          movedFile(successor, base),
        );
        const log = (await old.readFileToBuffer({
          path: "/data/handover.log",
        }))!.toString();
        expect(log).toMatch(/jazz handover-driver core .*: claimed: attempt 1/);
        expect(log).toMatch(/jazz handover-driver core .*: committed/);
        console.info(
          `handover e2e (functions gone): ${acked} commits carried over\n${log
            .split("\n")
            .filter((l) => l.includes("handover-driver"))
            .join("\n")}`,
        );
      },
      15 * 60_000,
    );
});
