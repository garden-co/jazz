import { randomUUID } from "node:crypto";
import { expect, it } from "vitest";
import { testApp } from "../testing/index.js";
import { startLocalJazzServer } from "../dev/dev-server.js";
import { createJazz, remote } from "./index.js";

it("admits new clients after an atomic deployment and readmits active clients after invalidation", async () => {
  const appId = randomUUID();
  const core = await startLocalJazzServer({ appId, inMemory: true });
  const app = testApp({ tables: { todos: { columns: { title: "string" } } } });
  const jazz = createJazz({
    app,
    permissions: { format: 1, tables: { todos: { read: "true", insert: "true" } } },
    store: remote({ url: core.url, appId, secret: core.adminSecret }),
    replicaGeneration: 3,
  });
  try {
    const client = await jazz.createClient();
    try {
      const db = client.db;
      await db.insert(app.todos, { title: "before" }).wait({ tier: "global" });
      const response = await fetch(`${core.url}/apps/${appId}/admin/replicas/invalidate`, {
        method: "POST",
        headers: { "X-Jazz-Admin-Secret": core.adminSecret },
      });
      expect(await response.json()).toEqual({ replicaGeneration: 4 });
      await expect
        .poll(async () => {
          try {
            return (await db.all(app.todos)).map((t) => t.title);
          } catch {
            return [];
          }
        })
        .toEqual(["before"]);
      await db.insert(app.todos, { title: "after" }).wait({ tier: "global" });
    } finally {
      await client.close({ timeoutMs: 0 });
    }
  } finally {
    await jazz.close();
    await core.stop();
  }
}, 20000);
