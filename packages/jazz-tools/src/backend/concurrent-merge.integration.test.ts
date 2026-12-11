import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { describe, expect, it } from "vitest";
import { createJazzClient, type BackendClientSession } from "./index.js";
import {
  deploy,
  startLocalJazzServer,
  startTestJazz,
  testApp,
  testPermissions,
  type TestJazz,
} from "../testing/index.js";

describe("finite concurrent local write convergence", () => {
  for (const withGSet of [false, true]) {
    const app = testApp({
      tables: {
        records: {
          columns: {
            title: "string",
            archived: "boolean",
            revision: "float",
            count: { type: "int", merge: "counter" },
            tags: withGSet ? { array: "string", merge: "g-set" } : { array: "string" },
          },
        },
      },
    });
    const permissionsFile = { format: 1, tables: { records: { read: "true" } } };
    const permissions = testPermissions(app, permissionsFile);
    for (const offline of [false, true]) {
      it(`settles a fresh editor with ${withGSet ? "GSet and Counter" : "Counter"} after concurrent ${offline ? "offline" : "online"} write chains`, async () => {
        const directory = await mkdtemp(join(tmpdir(), "jazz-concurrent-merge-test-"));
        const settings = {
          appId: randomUUID(),
          dataDir: join(directory, "server"),
          adminSecret: randomUUID(),
          backendSecret: randomUUID(),
        };
        let server = await startLocalJazzServer({ ...settings, schema: app, permissions });
        // Each editor is a client of an app's own Jazz (createJazz) in front of the core.
        const sessions: TestJazz[] = [];
        const clients: BackendClientSession[] = [];
        async function open() {
          const session = await startTestJazz({ app, permissions: permissionsFile, core: server });
          sessions.push(session);
          const client = await createJazzClient({
            app,
            permissions: permissionsFile,
            jazz: session.jazz,
            driver: { type: "memory" },
          });
          clients.push(client);
          return client.db;
        }
        try {
          await deploy({ ...settings, app, permissions: permissionsFile, serverUrl: server.url });
          const writer = await open();
          const id = randomUUID();
          await writer
            .upsert(app.records, id, {
              title: "seed",
              archived: false,
              revision: 0,
              count: 0,
              tags: ["seed"],
            })
            .wait({ tier: "global" });
          const observer = await open();
          await observer.all(app.records, { tier: "remote" });
          const port = server.port;
          if (offline) {
            await server.stop();
            await delay(300);
          }
          async function write(db: typeof writer, title: string) {
            let tail;
            for (let revision = 1; revision <= 100; revision++) {
              tail = db.upsert(app.records, id, {
                title,
                archived: false,
                revision,
                ...(offline ? { count: revision } : {}),
                tags: [title],
              });
              await tail.wait({ tier: "local" });
            }
            return () => tail!.wait({ tier: "global" });
          }
          const tails = await Promise.all([write(writer, "left"), write(observer, "right")]);
          if (offline) {
            server = await startLocalJazzServer({ ...settings, port });
            await Promise.all([writer.reconnect(), observer.reconnect()]);
          }
          await Promise.all(tails.map((settle) => settle()));
          await delay(1000);
          const editor = await open();
          expect(await editor.all(app.records, { tier: "remote" })).toMatchObject([
            { revision: 100, archived: false },
          ]);
          await editor.update(app.records, id, { archived: true }).wait({ tier: "global" });
          expect(await editor.all(app.records, { tier: "remote" })).toMatchObject([
            { revision: 100, archived: true },
          ]);
          const [settled] = await editor.all(app.records, { tier: "remote" });
          expect(settled.count).toBe(offline ? 200 : 0);
          if (withGSet)
            expect(settled.tags).toEqual(expect.arrayContaining(["seed", "left", "right"]));
          // A second ordinary child also settles; no application writes remain.
          await editor.update(app.records, id, { title: "settled" }).wait({ tier: "global" });
          await expect
            .poll(() => writer.all(app.records, { tier: "remote" }))
            .toMatchObject([{ title: "settled", revision: 100, archived: true }]);
        } finally {
          for (const client of clients) await client.close();
          for (const session of sessions.reverse()) await session.stop();
          await server.stop();
          await rm(directory, { recursive: true, force: true });
        }
      }, 30_000);
    }
  }
});
