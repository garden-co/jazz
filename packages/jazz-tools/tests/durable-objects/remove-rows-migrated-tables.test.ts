// `jazz.truncateHistory` and `jazz.eraseRows` on tables a migration created
// or renamed, on a real Jazz core in a Durable Object. The native server runs
// the same scenario in src/backend/remove-rows-migrated-tables.integration.test.ts.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, it } from "vitest";
import {
  migratedApp,
  migratedPermissions,
  originalApp,
  originalPermissions,
  refusesANameThatMeantTwoTables,
  removesRowsOfMigratedTables,
  retiredNameApp,
  retiredNamePermissions,
  reusedNameApp,
  reusedNamePermissions,
} from "../../src/backend/fixtures/migrated-tables.js";
import { createJazz, remote } from "../../src/backend/index.js";
import { bundleWorker } from "./bundle.js";
import { startDurableObjectCore } from "./harness.js";
import { hostBuilt } from "./host.js";

describe.skipIf(!hostBuilt && !process.env.CI)("removing rows on a Durable Object core", () => {
  const cleanups: Array<() => Promise<unknown>> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  it("truncates and erases rows of created and renamed tables, also after a restart", async () => {
    const script = await bundleWorker(join(__dirname, "real-core-worker.ts"));
    const persist = await mkdtemp(join(tmpdir(), "jazz-do-remove-rows-"));
    cleanups.push(() => rm(persist, { recursive: true, force: true }));

    await removesRowsOfMigratedTables(async (version) => {
      const core = await startDurableObjectCore({ script, persist });
      // Miniflare refuses to stop twice: the scenario stops each core itself,
      // and the cleanup only one it left running.
      let running = true;
      const stopCore = async () => {
        if (running) await core.dispose();
        running = false;
      };
      cleanups.push(stopCore);
      const store = remote({ url: core.url, appId: await core.appId(), secret: core.secret });
      const jazz = await createJazz({
        ...(version === "original"
          ? { app: originalApp, permissions: originalPermissions }
          : { app: migratedApp, permissions: migratedPermissions }),
        store,
      }).ready();
      cleanups.push(() => jazz.close());
      const client = await jazz.createClient();
      return {
        jazz,
        client,
        stop: async () => {
          await client.close();
          await jazz.close();
          await stopCore();
        },
      };
    });
  });

  it("refuses an old name that meant two tables", async () => {
    const script = await bundleWorker(join(__dirname, "real-core-worker.ts"));
    const core = await startDurableObjectCore({ script });
    cleanups.push(() => core.dispose());
    const appId = await core.appId();
    await refusesANameThatMeantTwoTables(async (version) => {
      const store = remote({ url: core.url, appId, secret: core.secret });
      const jazz = await createJazz({
        ...{
          original: { app: originalApp, permissions: originalPermissions },
          reused: { app: reusedNameApp, permissions: reusedNamePermissions },
          retired: { app: retiredNameApp, permissions: retiredNamePermissions },
        }[version],
        store,
      }).ready();
      cleanups.push(() => jazz.close());
      return jazz;
    });
  });
});
