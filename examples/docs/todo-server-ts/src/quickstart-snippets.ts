// #region quickstart-server-setup-ts
import { Hono } from "hono";
import { serve } from "@hono/node-server";
import { createJazz, createJazzClient, files, sqlite } from "jazz-tools/backend";
import { app as schemaApp } from "../jazz.generated.js";
import permissions from "../jazz.permissions.json" with { type: "json" };

// Your own auth decides who a request is (a session cookie, a header).
// `sessionExpiresAt`: when that session expires, in Unix seconds.
declare function currentUser(
  request: Request,
): Promise<{ id: string; sessionExpiresAt: number } | null>;

const jazz = createJazz({
  app: schemaApp,
  permissions,
  store: sqlite({ path: "./data/jazz", blobs: files() }),
  async authenticate(request) {
    const user = await currentUser(request);
    return user ? { userId: user.id, expiresAt: user.sessionExpiresAt } : null;
  },
});
// Your backend's client of that Jazz: it reads and writes, as a request's
// user or with backend authority. One for the server's lifetime.
const client = await createJazzClient({
  app: schemaApp,
  permissions,
  jazz,
  driver: { type: "memory" },
});
const api = new Hono();
// #endregion quickstart-server-setup-ts

// #region quickstart-server-write-ts
api.post("/api/todos", async (c) => {
  const session = await jazz.sessionFor(c.req.raw);
  if (!session) return c.json({ error: "Account required" }, 401);
  const db = await client.forUser(session);
  const { title } = await c.req.json();

  const { value: todo } = db.insert(schemaApp.todos, {
    title,
    done: false,
    owner_id: session.account,
  });

  return c.json(todo, 201);
});
// #endregion quickstart-server-write-ts

// #region quickstart-server-read-ts
api.get("/api/todos", async (c) => {
  const session = await jazz.sessionFor(c.req.raw);
  if (!session) return c.json({ error: "Account required" }, 401);
  const db = await client.forUser(session);
  const todos = await db.all(
    schemaApp.todos.where({ done: false }).orderBy("title", "asc").limit(100),
  );
  return c.json(todos);
});
// #endregion quickstart-server-read-ts

// #region quickstart-server-update-ts
api.patch("/api/todos/:id", async (c) => {
  const session = await jazz.sessionFor(c.req.raw);
  if (!session) return c.json({ error: "Account required" }, 401);
  const db = await client.forUser(session);
  const { id } = c.req.param();
  const { done } = await c.req.json();
  db.update(schemaApp.todos, id, { done });
  return c.json({ ok: true });
});

api.delete("/api/todos/:id", async (c) => {
  const session = await jazz.sessionFor(c.req.raw);
  if (!session) return c.json({ error: "Account required" }, 401);
  const db = await client.forUser(session);
  const { id } = c.req.param();
  db.delete(schemaApp.todos, id);
  return c.json({ ok: true });
});
// #endregion quickstart-server-update-ts

// #region quickstart-server-listen-ts
serve({ fetch: api.fetch, port: 3000 }, (info) => {
  console.log(`Server running on http://localhost:${info.port}`);
});
// #endregion quickstart-server-listen-ts
