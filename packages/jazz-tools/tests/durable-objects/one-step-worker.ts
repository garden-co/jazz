// The all-Cloudflare deployment as the docs show it: `jazzWorker`, two
// Durable Object bindings, and no secret.
import {
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  durableObjects,
} from "jazz-tools/backend";
import { jazzWorker, type JazzWorkerEnv } from "jazz-tools/cloudflare";
import { app } from "./backend-app.generated.js";

const permissions = { format: 1, tables: { todos: { read: "true", insert: "true" } } };

const worker = jazzWorker(
  (env: JazzWorkerEnv) => {
    const jazz = createJazz({
      app,
      permissions,
      store: durableObjects({ binding: env.JAZZ }),
      authenticate: (request) => acceptDeviceAccounts(request),
    });
    return {
      jazz,
      async fetch(request: Request) {
        const url = new URL(request.url);
        try {
          if (url.pathname === "/app-id") return new Response((await jazz.ready()).appId);
          if (url.pathname === "/todos") {
            const title = request.method === "POST" ? await request.text() : null;
            // A client per request: nothing a Worker's request opens may outlive it.
            const client = await createJazzClient({
              app,
              permissions,
              jazz,
              driver: { type: "memory" },
            });
            try {
              if (title !== null) {
                await client.db.insert(app.todos, { title, done: false }).wait({ tier: "global" });
                return new Response("ok");
              }
              const todos = await client.db.all(app.todos);
              return Response.json(todos.map((todo) => todo.title).sort());
            } finally {
              await client.close();
            }
          }
        } catch (error) {
          return new Response(String((error as Error)?.stack ?? error), { status: 500 });
        }
        return new Response("Not found", { status: 404 });
      },
    };
  },
  { blobs: "sqlite" },
);

export const { JazzCore, JazzBackend } = worker;
export default worker;
