// `jazz.truncateHistory` and `jazz.eraseRows` on tables a migration created
// or renamed, on the native server. The Durable Object core runs the same
// scenario in tests/durable-objects/remove-rows-migrated-tables.test.ts.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, request as httpRequest } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { startLocalJazzServer } from "../dev/dev-server.js";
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
} from "./fixtures/migrated-tables.js";
import { createJazz, remote } from "./index.js";

describe("removing rows of tables a migration created or renamed", () => {
  const cleanups: Array<() => Promise<unknown>> = [];
  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  });

  it("truncates and erases them by their current names, also after a restart", async () => {
    const dataDir = await mkdtemp(join(tmpdir(), "jazz-remove-rows-"));
    cleanups.push(() => rm(dataDir, { recursive: true, force: true }));
    const appId = randomUUID();

    await removesRowsOfMigratedTables(async (version) => {
      const core = await startLocalJazzServer({ appId, dataDir });
      cleanups.push(() => core.stop());
      const store = remote({ url: core.url, appId, secret: core.adminSecret });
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
          await core.stop();
        },
      };
    });
  }, 60_000);

  it("refuses an old name that meant two tables", async () => {
    const appId = randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    await refusesANameThatMeantTwoTables(async (version) => {
      const store = remote({ url: core.url, appId, secret: core.adminSecret });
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
  }, 60_000);

  // A backend from before the hash was sent: what this one sends, without it.
  it("answers a backend that states no schema version as before", async () => {
    const appId = randomUUID();
    const core = await startLocalJazzServer({ appId, inMemory: true });
    cleanups.push(() => core.stop());
    const older = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        let body = Buffer.concat(chunks);
        if (request.url?.endsWith("/admin/rows/erase")) {
          const { schemaHash, ...rest } = JSON.parse(body.toString()) as Record<string, unknown>;
          expect(schemaHash).toMatch(/^[0-9a-f]{64}$/);
          body = Buffer.from(JSON.stringify(rest));
        }
        const {
          "content-length": _length,
          "transfer-encoding": _coding,
          ...headers
        } = request.headers;
        const upstream = httpRequest(
          new URL(request.url ?? "/", core.url),
          {
            method: request.method,
            headers: {
              ...headers,
              host: new URL(core.url).host,
              ...(body.length > 0 ? { "content-length": body.length } : {}),
            },
          },
          (answer) => {
            response.writeHead(answer.statusCode ?? 502, answer.headers);
            answer.pipe(response);
          },
        );
        upstream.end(body);
      });
    });
    await new Promise<void>((resolve) => older.listen(0, "127.0.0.1", resolve));
    cleanups.push(() => new Promise<void>((resolve) => older.close(() => resolve())));
    const url = `http://127.0.0.1:${(older.address() as AddressInfo).port}`;
    const through = async (url: string, version: "original" | "migrated") => {
      const jazz = await createJazz({
        ...(version === "original"
          ? { app: originalApp, permissions: originalPermissions }
          : { app: migratedApp, permissions: migratedPermissions }),
        store: remote({ url, appId, secret: core.adminSecret }),
      }).ready();
      cleanups.push(() => jazz.close());
      return jazz;
    };
    // The core opens at the original version, then admits the migrated one.
    await through(core.url, "original");
    const jazz = await through(url, "migrated");

    expect((await jazz.eraseRows("plants", [randomUUID()])).rows).toEqual([]);
    await expect(jazz.eraseRows(migratedApp.pots, [randomUUID()])).rejects.toThrow(
      /unknown table `pots`/,
    );
  }, 60_000);
});
