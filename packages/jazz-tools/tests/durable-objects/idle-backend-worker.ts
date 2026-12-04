// An app's whole Cloudflare deployment whose backend object closes its Jazz
// soon after it goes idle (`idleCloseSeconds`), with test routes:
// - `/test/core-sockets`: how many sockets the core holds open;
// - `/test/backend`: the backend object's generation (a new one after an
//   eviction) and how many Jazzes `make` opened;
// - `/test/subscribe`, `/test/unsubscribe`: an app subscription on `jazz.db`
//   held across requests;
// - `/test/begin`, `/test/commit`: an app transaction held across requests.
import { acceptDeviceAccounts, createJazz, durableObjects, jazzBackend } from "jazz-tools/backend";
import { createJazzCore } from "jazz-tools/durable-object";
import { app } from "./backend-app.generated.js";

const permissions = { format: 1, tables: { todos: { read: "true", insert: "true" } } };

interface Env {
  JAZZ: Parameters<typeof durableObjects>[0] extends { binding: infer B } ? B : never;
  JAZZ_BACKEND: { idFromName(name: string): unknown; get(id: unknown): { fetch: Fetch } };
  JAZZ_CORE_SECRET: string;
}
type Fetch = (request: Request) => Promise<Response>;

export class JazzCore extends createJazzCore({ blobs: "sqlite" }) {
  override async fetch(request: Request): Promise<Response> {
    if (new URL(request.url).pathname === "/test/core-sockets") {
      const sockets = (this as unknown as { sockets?: Map<unknown, unknown> }).sockets;
      return Response.json(sockets?.size ?? 0);
    }
    return super.fetch(request);
  }
}

/** How many Jazzes `make` opened, in this isolate. */
let opened = 0;
/** Opens and (slowed) closes, in order: no open may fall inside a close. */
const timeline: string[] = [];
/** How long each close is held back, so a request can arrive during it. */
const CLOSE_DELAY_MS = 500;

const Backend = jazzBackend(
  (env: Env) => {
    opened += 1;
    const jazz = createJazz({
      app,
      permissions,
      store: durableObjects({ binding: env.JAZZ, secret: env.JAZZ_CORE_SECRET }),
      authenticate: (request) => acceptDeviceAccounts(request),
    });
    timeline.push("open");
    const close = jazz.close.bind(jazz);
    jazz.close = async () => {
      timeline.push("close-start");
      try {
        await new Promise((resolve) => setTimeout(resolve, CLOSE_DELAY_MS));
        await close();
      } finally {
        timeline.push("close-end");
      }
    };
    let stop: (() => void) | undefined;
    let tx: ReturnType<typeof jazz.db.beginTransaction> | undefined;
    return {
      jazz,
      async fetch(request: Request) {
        const url = new URL(request.url);
        try {
          if (url.pathname === "/todos" && request.method === "POST") {
            await jazz.db
              .insert(app.todos, { title: await request.text(), done: false })
              .wait({ tier: "global" });
            return new Response("ok");
          }
          if (url.pathname === "/todos") {
            return Response.json((await jazz.db.all(app.todos)).map((todo) => todo.title).sort());
          }
          if (url.pathname === "/test/subscribe") {
            await jazz.ready();
            stop = jazz.db.subscribe(app.todos, () => {});
            return new Response("subscribed");
          }
          if (url.pathname === "/test/unsubscribe") {
            stop?.();
            stop = undefined;
            return new Response("unsubscribed");
          }
          if (url.pathname === "/test/close") {
            await jazz.close();
            return new Response("closed");
          }
          if (url.pathname === "/test/begin") {
            await jazz.ready();
            tx = jazz.db.beginTransaction();
            tx.insert(app.todos, { title: await request.text(), done: false });
            return new Response("begun");
          }
          if (url.pathname === "/test/commit") {
            await tx!.commit().wait({ tier: "global" });
            tx = undefined;
            return new Response("committed");
          }
        } catch (error) {
          return new Response(String((error as Error)?.stack ?? error), { status: 500 });
        }
        return new Response("Not found", { status: 404 });
      },
    };
  },
  { idleCloseSeconds: 0.5 },
);

export class JazzBackend extends Backend {
  readonly generation = crypto.randomUUID();
  override async fetch(request: Request): Promise<Response> {
    if (new URL(request.url).pathname === "/test/backend") {
      return Response.json({ generation: this.generation, opened, timeline });
    }
    return super.fetch(request);
  }
}

export default {
  fetch(request: Request, env: Env) {
    if (new URL(request.url).pathname === "/test/core-sockets") {
      const core = env.JAZZ as unknown as Env["JAZZ_BACKEND"];
      return core.get(core.idFromName("jazz")).fetch(request);
    }
    return env.JAZZ_BACKEND.get(env.JAZZ_BACKEND.idFromName("app")).fetch(request);
  },
};
