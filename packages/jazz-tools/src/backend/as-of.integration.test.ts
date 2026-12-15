import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import {
  deploy,
  startLocalJazzServer,
  startTestJazz,
  testApp,
  type TestJazz,
} from "../testing/index.js";

const tick = () => new Promise((resolve) => setTimeout(resolve, 20));

describe("reading as of a past time through the native backend", () => {
  it("reads the server's rows as they were, and says when", async () => {
    const app = testApp({
      tables: {
        projects: { columns: { name: "string" } },
        notes: {
          columns: { text: "string", projectId: "uuid" },
          relations: { project: { rel: "projects", column: "projectId" } },
        },
      },
    });
    const permissions = { format: 1, tables: {} } as const;
    const server = await startLocalJazzServer({ appId: randomUUID(), inMemory: true });
    const sessions: TestJazz[] = [];
    const openSession = async () => {
      const session = await startTestJazz({ app, permissions, core: server });
      sessions.push(session);
      return (await session.jazz.createClient()).db;
    };
    try {
      await deploy({
        serverUrl: server.url,
        appId: server.appId,
        adminSecret: server.adminSecret,
        app,
        permissions,
      });
      const writer = await openSession();
      const project = await writer.insert(app.projects, { name: "then" }).wait({ tier: "global" });
      const note = await writer
        .insert(app.notes, { text: "then", projectId: project.id })
        .wait({ tier: "global" });
      await tick();
      const then = new Date();
      await tick();
      await writer.update(app.notes, note.id, { text: "now" }).wait({ tier: "global" });
      await writer.update(app.projects, project.id, { name: "now" }).wait({ tier: "global" });
      const gone = await writer
        .insert(app.notes, { text: "later", projectId: project.id })
        .wait({ tier: "global" });

      // A session that never held the rows, and the one that wrote them.
      for (const db of [await openSession(), writer]) {
        const past = await db.allAsOf(app.notes, then);
        expect(past.rows.map((row) => row.text)).toEqual(["then"]);
        expect(past.asOf).toEqual(then);
        const one = await db.oneAsOf(app.notes.where({ id: note.id }), then);
        expect(one.row?.text).toBe("then");
        // A client can't yet read nested rows as of a time.
        await expect(db.allAsOf(app.notes.include({ project: true }), then)).rejects.toThrow(
          /Reading `notes` through nested relations as of a time on a client is not supported yet \(https:\/\/github\.com\/garden-co\/jazz\/issues\/6702\)/,
        );

        // The present is untouched by the read of the past.
        const present = await db.all(app.notes, { tier: "remote" });
        expect(present.map((row) => row.text).sort()).toEqual(["later", "now"]);

        // Before anything was written, and after the server's latest commit.
        expect((await db.allAsOf(app.notes, 0)).rows).toEqual([]);
        const later = await db.allAsOf(app.notes, Date.now() + 60_000);
        expect(later.rows.map((row) => row.text).sort()).toEqual(["later", "now"]);
        expect(later.asOf.getTime()).toBeLessThanOrEqual(Date.now());
      }

      // A row deleted since still shows as it was.
      await tick();
      const beforeDelete = new Date();
      await tick();
      await writer.delete(app.notes, gone.id).wait({ tier: "global" });
      const deleted = await writer.allAsOf(app.notes.where({ id: gone.id }), beforeDelete);
      expect(deleted.rows.map((row) => row.text)).toEqual(["later"]);
      expect(await writer.all(app.notes.where({ id: gone.id }), { tier: "remote" })).toEqual([]);
    } finally {
      for (const session of sessions) await session.stop();
      await server.stop();
    }
  }, 60_000);
});
