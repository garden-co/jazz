// Jazz ships two WASM builds: the full one, and a plain one without end-to-end
// encryption, which apps that declare none load. Both keep the same store, so a
// store written under one build opens under the other.
import { describe, expect, it } from "vitest";
import { commands } from "vitest/browser";
import fullGlueUrl from "jazz-wasm?url";
import { createBrowserTestDb as createDb, uniqueDbName } from "./support.js";
import { todos, allTodos, useSharedWorkerBridgeHarness } from "./worker-bridge-harness.js";

declare module "vitest/browser" {
  interface BrowserCommands {
    /** Every WASM request the dev server got, path and query. */
    wasmRequests(): Promise<string[]>;
  }
}

// An app that names its own binary loads the full build, whatever its schema.
// A version of its own marks this test's requests for it.
const fullWasmUrl = new URL("jazz_wasm_bg.wasm", new URL(fullGlueUrl, location.href)).href;
function fullBuild() {
  const wasmVersion = `full-build-${crypto.randomUUID()}`;
  return { wasmVersion, runtimeSources: { wasmUrl: fullWasmUrl, wasmVersion } };
}

/** How often the dev server has served the plain binary. */
async function plainBuildFetches(): Promise<number> {
  return (await commands.wasmRequests()).filter((url) => url.includes("jazz_wasm_plain_bg.wasm"))
    .length;
}

/** How often the dev server served the full binary at `wasmVersion`. */
async function fullBuildFetches(wasmVersion: string): Promise<number> {
  return (await commands.wasmRequests()).filter(
    (url) => url.includes("jazz_wasm_bg.wasm") && url.includes(wasmVersion),
  ).length;
}

describe("a store under both WASM builds", () => {
  const { track, untrack } = useSharedWorkerBridgeHarness();

  async function writeThenReopen(
    first: object,
    second: object,
  ): Promise<{ before: string[]; after: string[] }> {
    const config = { appId: crypto.randomUUID(), driver: { type: "persistent" as const } };
    const dbName = uniqueDbName("wasm-builds");
    const writer = track(
      await createDb({ ...config, ...first, driver: { type: "persistent", dbName } }),
    );
    await writer.insert(todos, { title: "written", done: false }).wait({ tier: "local" });
    const before = (await writer.all(allTodos)).map((row) => row.title);
    await writer.shutdown();
    untrack(writer);

    const reader = track(
      await createDb({ ...config, ...second, driver: { type: "persistent", dbName } }),
    );
    await reader.insert(todos, { title: "added", done: false }).wait({ tier: "local" });
    const after = (await reader.all(allTodos)).map((row) => row.title).sort();
    await reader.shutdown();
    untrack(reader);
    return { before, after };
  }

  it("opens a store written under the full build with the plain one", async () => {
    const { wasmVersion, runtimeSources } = fullBuild();
    const plainBefore = await plainBuildFetches();
    expect(await writeThenReopen({ runtimeSources }, {})).toEqual({
      before: ["written"],
      after: ["added", "written"],
    });
    // The writer's worker loaded the full build, the reader's the plain one.
    expect(await fullBuildFetches(wasmVersion)).toBeGreaterThan(0);
    expect(await plainBuildFetches()).toBeGreaterThan(plainBefore);
  }, 60_000);

  it("opens a store written under the plain build with the full one", async () => {
    const { wasmVersion, runtimeSources } = fullBuild();
    const plainBefore = await plainBuildFetches();
    expect(await writeThenReopen({}, { runtimeSources })).toEqual({
      before: ["written"],
      after: ["added", "written"],
    });
    expect(await plainBuildFetches()).toBeGreaterThan(plainBefore);
    expect(await fullBuildFetches(wasmVersion)).toBeGreaterThan(0);
  }, 60_000);

  it("keeps a store in one build's worker at a time", async () => {
    const { runtimeSources } = fullBuild();
    const config = {
      appId: crypto.randomUUID(),
      driver: { type: "persistent" as const, dbName: uniqueDbName("wasm-builds-fence") },
    };
    const full = track(await createDb({ ...config, runtimeSources }));
    await full.insert(todos, { title: "written", done: false }).wait({ tier: "local" });
    // The plain build's worker is another realm: it waits for the store.
    await expect(createDb(config)).rejects.toThrow("active in another Jazz SharedWorker realm");
    await full.shutdown();
    untrack(full);

    const plain = track(await createDb(config));
    expect((await plain.all(allTodos)).map((row) => row.title)).toEqual(["written"]);
    await plain.shutdown();
    untrack(plain);
  }, 60_000);
});
