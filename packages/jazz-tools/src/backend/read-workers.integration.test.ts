import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { files } from "./blobs.js";
import type { JazzCoreOpenContext, JazzCoreTransport } from "./core-provider.js";
import { createJazz } from "./create-jazz.js";
import { testApp } from "../testing/index.js";
import { sqlite } from "./native-provider.js";
import { checkReadWorkers } from "./read-workers.js";
import { vercel } from "./vercel-provider.js";
import { startScript } from "./vercel-store.js";

const cleanups: (() => Promise<void> | void)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function tempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "jazz-read-workers-"));
  cleanups.push(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

const app = testApp({ tables: { todos: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { todos: { read: "true", insert: "true" } } };

/**
 * What the core a `sqlite()` store opens says about its read workers on
 * `/health`, once `createJazz` has given it the app (its workers start
 * with the app's store).
 */
async function readWorkersOf(store: ReturnType<typeof sqlite>): Promise<unknown> {
  let transport: JazzCoreTransport | undefined;
  // The store as createJazz opens it, keeping the core's transport.
  const watched = Object.assign(Object.create(store) as typeof store, {
    open: (context: JazzCoreOpenContext) =>
      store.open({
        ...context,
        connect: (opened, options) => {
          transport = opened;
          return context.connect(opened, options);
        },
      }),
  });
  const jazz = await createJazz({ app, permissions, store: watched }).ready();
  cleanups.push(() => jazz.close());
  const reply = await transport!.handle("GET", "/health", [], new Uint8Array(), {} as never);
  expect(reply.status).toBe(200);
  return (JSON.parse(new TextDecoder().decode(reply.body)) as { readWorkers?: unknown })
    .readWorkers;
}

/** Run `body` with `JAZZ_READ_WORKERS` set to `value` (unset for `undefined`). */
async function withEnv<T>(value: string | undefined, body: () => Promise<T>): Promise<T> {
  const before = process.env.JAZZ_READ_WORKERS;
  if (value === undefined) delete process.env.JAZZ_READ_WORKERS;
  else process.env.JAZZ_READ_WORKERS = value;
  try {
    return await body();
  } finally {
    if (before === undefined) delete process.env.JAZZ_READ_WORKERS;
    else process.env.JAZZ_READ_WORKERS = before;
  }
}

describe("readWorkers", () => {
  it('takes a whole number, "auto" or "off", and refuses anything else', () => {
    for (const value of [undefined, 0, 1, 3, "auto", "off"]) {
      expect(checkReadWorkers("sqlite", value)).toBe(value);
    }
    for (const value of [-1, 1.5, Number.NaN, "2", "none", true, null]) {
      expect(() => checkReadWorkers("sqlite", value)).toThrow(
        /sqlite\(\): readWorkers must be a whole number of read workers \(0 for none\), "auto" or "off"/,
      );
    }
    expect(() => sqlite({ path: "x", blobs: files(), readWorkers: "none" as never })).toThrow(
      /sqlite\(\): readWorkers/,
    );
    const options = { namespace: "test", region: "iad1", blobs: files() };
    expect(() => vercel({ ...options, readWorkers: -2 })).toThrow(/vercel\(\): readWorkers/);
  });

  it("reaches the core a sqlite() store opens, ahead of JAZZ_READ_WORKERS", async () => {
    // The option wins over the variable, either way round.
    await withEnv("off", async () => {
      const store = sqlite({ path: await tempDir(), blobs: files(), readWorkers: 3 });
      expect(await readWorkersOf(store)).toMatchObject({ workers: 3 });
    });
    await withEnv("3", async () => {
      const store = sqlite({ path: await tempDir(), blobs: files(), readWorkers: "off" });
      expect(await readWorkersOf(store)).toBeUndefined();
    });
    // Unset, the variable decides.
    await withEnv("2", async () => {
      const store = sqlite({ path: await tempDir(), blobs: files() });
      expect(await readWorkersOf(store)).toMatchObject({ workers: 2 });
    });
    await withEnv(undefined, async () => {
      // Neither set: none.
      const unset = sqlite({ path: await tempDir(), blobs: files() });
      expect(await readWorkersOf(unset)).toBeUndefined();
      // "auto" in this process, which has no memory governor: one.
      const auto = sqlite({ path: await tempDir(), blobs: files(), readWorkers: "auto" });
      expect(await readWorkersOf(auto)).toMatchObject({ workers: 1 });
    });
  });

  it("can't change while its store is open in this process", async () => {
    const path = await tempDir();
    const open = sqlite({ path, blobs: files(), readWorkers: 2 });
    expect(() => open.reload(sqlite({ path, blobs: files(), readWorkers: 2 }))).not.toThrow();
    expect(() => open.reload(sqlite({ path, blobs: files(), readWorkers: 3 }))).toThrow(
      /restart the process to change readWorkers/,
    );
  });

  it("reaches a vercel() core: its Sandbox's serveCore, and the local store in dev", () => {
    const trust = { issuer: "https://oidc.example", audience: "aud", subject: "sub" };
    const options = (script: string) =>
      JSON.parse(/"\$app_id" '(.*)'$/m.exec(script)![1]!) as Record<string, unknown>;
    const url = "https://example.invalid/core.tgz";
    expect(
      options(startScript("2.0.0", url, trust, undefined, "", "core", { readWorkers: 4 }))
        .readWorkers,
    ).toBe(4);
    expect(options(startScript("2.0.0", url, trust, undefined, "", "core")).readWorkers).toBe(
      undefined,
    );
    // Off a serverless host, vercel() runs its local sqlite() store.
    const local = vercel({ namespace: "test", region: "iad1", blobs: files(), readWorkers: 2 });
    expect((local as { readWorkers?: unknown }).readWorkers).toBe(2);
  });
});
