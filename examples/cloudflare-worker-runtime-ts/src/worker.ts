import { createJazzClient, type AccountStore, type Db } from "jazz-tools";
import jazzWasmModule from "jazz-wasm/pkg/jazz_wasm_bg.wasm";
import { app } from "./jazz.generated.js";

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body, null, 2), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
    },
  });
}

// This smoke example deliberately has one disposable device account per
// request. An app with users runs createJazz in the Worker (jazzWorker from
// jazz-tools/cloudflare), and its routes act for a request's user with
// `client.forUser(await jazz.sessionFor(request))`, on a client of that Jazz
// opened and closed within the request.
function openRequestSession() {
  let stored: string | null = null;
  const store: AccountStore = {
    async read() {
      return stored;
    },
    async update(transform) {
      stored = transform(stored);
    },
  };
  return createJazzClient({
    // No server: Jazz runs on this request only, with no sync.
    serverUrl: null,
    client: () => import("jazz-tools/local-first"),
    initial: "device",
    store,
    driver: { type: "memory" },
    runtimeSources: { wasmModule: jazzWasmModule },
  });
}

async function listTodos(db: Db) {
  return db.all(app.todos);
}

async function handleSmoke(db: Db): Promise<Response> {
  const title = `workerd-${crypto.randomUUID().slice(0, 8)}`;
  const { value: inserted } = db.insert(app.todos, {
    title,
    done: false,
  });
  const todos = await listTodos(db);

  return json({
    ok: true,
    runtime: "cloudflare-workers",
    wasmInit: "runtimeSources.wasmModule",
    insertedId: inserted.id,
    todoCount: todos.length,
    todos,
  });
}

export default {
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/") {
      return json({
        ok: true,
        example: "cloudflare-worker-runtime-ts",
        verify: {
          smoke: "GET /smoke",
        },
      });
    }

    if (url.pathname === "/smoke") {
      const session = await openRequestSession();
      try {
        return await handleSmoke(session.db);
      } finally {
        await session.close();
      }
    }

    return json(
      {
        ok: false,
        error: "Not found",
      },
      404,
    );
  },
};
