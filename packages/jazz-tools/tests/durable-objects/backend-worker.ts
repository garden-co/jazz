// An app's whole Cloudflare deployment in one Worker, wired by hand: the core
// (`JazzCore`), the Worker serving createJazz's routes itself, the
// `JazzBackend` object for HTTP stream sessions, and a tiny todos API on a
// client opened per request.
import {
  CoreRedirectError,
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  remote,
  type Jazz,
} from "jazz-tools/backend";
import {
  durableObjects,
  jazzBackend,
  jazzWorkerFetch,
  type BackendNamespace,
  type JazzBackendApp,
  createJazzCore,
} from "jazz-tools/cloudflare";
import { app } from "./backend-app.generated.js";

export const JazzCore = createJazzCore({ blobs: "sqlite" });

interface Env {
  JAZZ: Parameters<typeof durableObjects>[0] extends { binding: infer B } ? B : never;
  JAZZ_BACKEND: BackendNamespace;
  JAZZ_CORE_SECRET: string;
  /** Test switch: the backend presents this secret instead of the core's. */
  TEST_BACKEND_SECRET?: string;
  TEST_CORE_URL?: string;
  TEST_REMOTE_APP_ID?: string;
  /** Test switch: `authenticate` lets no one in. */
  TEST_REFUSE_ALL?: string;
  /** Test switch: the Worker refuses socket upgrades, as some networks do. */
  TEST_REFUSE_UPGRADES?: string;
}

const permissions = {
  format: 1,
  tables: { todos: { read: "true", insert: "true", update: "true" } },
};

/** Run `work` on a client of `jazz` opened for this request alone. */
async function withClient<T>(
  jazz: Jazz,
  work: (client: Awaited<ReturnType<typeof createJazzClient>>) => Promise<T>,
): Promise<T> {
  const client = await jazz.createClient();
  try {
    return await work(client);
  } finally {
    await client.close();
  }
}

function make(env: Env): JazzBackendApp {
  const secret = env.TEST_BACKEND_SECRET ?? env.JAZZ_CORE_SECRET;
  const jazz = createJazz({
    app,
    permissions,
    store: env.TEST_CORE_URL
      ? env.TEST_REMOTE_APP_ID
        ? remote({ url: env.TEST_CORE_URL, appId: env.TEST_REMOTE_APP_ID, secret })
        : durableObjects({ url: env.TEST_CORE_URL, secret })
      : durableObjects({ binding: env.JAZZ, secret }),
    authenticate: (request) => (env.TEST_REFUSE_ALL ? null : acceptDeviceAccounts(request)),
    // These tests' device clients sign in with Ed25519 keys they never
    // publish: keep accepting them, as an app keeping older clients does.
    deviceAccounts: { classicalKeys: "accept" },
  });
  return {
    jazz,
    async fetch(request: Request) {
      const url = new URL(request.url);
      try {
        if (url.pathname === "/todos" && request.method === "POST") {
          const title = await request.text();
          await withClient(jazz, (client) =>
            client.db.insert(app.todos, { title, done: false }).wait({ tier: "global" }),
          );
          return new Response("ok");
        }
        if (url.pathname === "/rename" && request.method === "POST") {
          const { from, to } = (await request.json()) as { from: string; to: string };
          await jazz.createAccountFor("bob");
          await withClient(jazz, async (client) => {
            const todo = await client.db.one(app.todos.where({ title: from }));
            const bob = await client.forUser({ userId: "bob", claims: {} });
            await bob.update(app.todos, todo!.id, { title: to }).wait({ tier: "global" });
          });
          return new Response("ok");
        }
        if (url.pathname === "/app-id") return new Response((await jazz.ready()).appId);
        if (url.pathname === "/todos") {
          const todos = await withClient(jazz, (client) => client.db.all(app.todos));
          return Response.json(todos.map((todo) => todo.title).sort());
        }
      } catch (error) {
        if (error instanceof CoreRedirectError) {
          const { name, url, location, message } = error;
          return Response.json({ name, url, location, message }, { status: 500 });
        }
        return new Response(String((error as Error)?.stack ?? error), { status: 500 });
      }
      return new Response("Not found", { status: 404 });
    },
  };
}

/** The header the `JazzBackend` object marks its answers with, for the tests to see who served. */
const SERVED_BY_OBJECT = "x-test-served-by-backend-object";

export const JazzBackend = jazzBackend((env: Env): JazzBackendApp => {
  const { jazz } = make(env);
  const handle = async (request: Request) => {
    const response = await jazz.handle(request);
    const marked = new Response(response.body, response);
    marked.headers.set(SERVED_BY_OBJECT, "1");
    return marked;
  };
  return { jazz: Object.assign(Object.create(jazz) as Jazz, { handle }) };
});

const workerFetch = jazzWorkerFetch(make);
export default {
  fetch(request: Request, env: Env) {
    if (env.TEST_REFUSE_UPGRADES && request.headers.get("upgrade")) {
      return new Response("upgrades refused", { status: 400 });
    }
    return workerFetch(request, env);
  },
};
