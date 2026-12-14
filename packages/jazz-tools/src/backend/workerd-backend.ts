/**
 * Jazz in a Cloudflare Worker. The Worker serves `createJazz`'s routes
 * itself: a browser's sync socket is relayed to the core inside the request
 * that holds it, and nothing a request opens outlives it, so the Worker
 * needs no Durable Object of its own and an open, quiet socket costs it no
 * CPU. The core (a Durable Object reached through `durableObjects()`) sleeps
 * between messages.
 *
 * The one exception is the HTTP stream, the fallback for clients whose
 * network blocks WebSockets: a stream session's later requests must reach
 * the instance that opened it, which a Worker's requests don't. Those go to
 * one Durable Object, `JazzBackend`, which serves them with a Jazz of its
 * own. It is awake while a stream is open, and holds nothing otherwise.
 *
 * `jazzWorker` (`jazz-tools/cloudflare`) wires this up; by hand:
 *
 * ```ts
 * import { createJazz } from "jazz-tools/backend";
 * import { createJazzCore, durableObjects, jazzBackend, jazzWorkerFetch } from "jazz-tools/cloudflare";
 *
 * const make = (env: Env) => {
 *   const jazz = createJazz({ app, permissions, authenticate, store: durableObjects({ binding: env.JAZZ }) });
 *   return { jazz, fetch: routes(jazz).fetch };
 * };
 * export const JazzCore = createJazzCore({ blobs: "sqlite" });
 * export const JazzBackend = jazzBackend(make);
 * export default { fetch: jazzWorkerFetch(make) };
 * ```
 *
 * with the bindings `JAZZ` (class `JazzCore`) and `JAZZ_BACKEND` (class
 * `JazzBackend`).
 */
import type { Jazz } from "./create-jazz.js";

/** What the app's Worker runs: its Jazz, and its own routes. */
export interface JazzBackendApp {
  readonly jazz: Jazz;
  /** The app's routes: everything outside `jazz.basePath`. */
  fetch?(request: Request): Response | Promise<Response>;
}

/** A Durable Object namespace binding, as the Worker reaches `JazzBackend` through it. */
export interface BackendNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(request: Request): Promise<Response> };
}

/** The name of the app's one `JazzBackend` object. */
const BACKEND_OBJECT_NAME = "app";

/** An HTTP stream session's routes, under `basePath`: its opening, its sends and its end. */
const STREAM_ROUTE = /^\/apps\/[^/]+\/stream(?:\/[^/]+)?$/;

/**
 * Each isolate's app, by the Worker's `env`: `make` runs once per isolate,
 * and its Jazz serves every request the isolate takes.
 */
function isolateApp<Env extends object>(
  make: (env: Env) => JazzBackendApp,
): (env: Env) => JazzBackendApp {
  const apps = new WeakMap<Env, JazzBackendApp>();
  return (env) => {
    let app = apps.get(env);
    if (!app) {
      app = make(env);
      apps.set(env, app);
    }
    return app;
  };
}

/**
 * The Worker's `fetch`: Jazz's routes (under the Jazz's `basePath`) in the
 * Worker, its HTTP stream sessions in the `JazzBackend` object
 * (`env.JAZZ_BACKEND`), and everything else to the app's own `fetch`.
 */
export function jazzWorkerFetch<Env extends { readonly JAZZ_BACKEND: BackendNamespace }>(
  make: (env: Env) => JazzBackendApp,
): (request: Request, env: Env) => Promise<Response> {
  const appOf = isolateApp(make);
  return async (request, env) => {
    const app = appOf(env);
    const inner = innerPath(new URL(request.url).pathname, app.jazz.basePath);
    if (inner !== null && STREAM_ROUTE.test(inner)) return backendObject(env).fetch(request);
    if (inner !== null) return app.jazz.handle(request);
    if (app.fetch) return app.fetch(request);
    return new Response("Not found", { status: 404 });
  };
}

/**
 * The `JazzBackend` Durable Object class: export it from the Worker (bound
 * as `JAZZ_BACKEND`). It serves the HTTP stream sessions the Worker sends
 * it, with the Jazz `make` returns, made on its first request.
 */
export function jazzBackend<Env extends object>(
  make: (env: Env) => JazzBackendApp,
): new (ctx: unknown, env: Env) => { fetch(request: Request): Promise<Response> } {
  return class JazzBackend {
    #app: JazzBackendApp | undefined;
    constructor(
      readonly ctx: unknown,
      readonly env: Env,
    ) {}

    fetch(request: Request): Promise<Response> {
      this.#app ??= make(this.env);
      return this.#app.jazz.handle(request);
    }
  };
}

function backendObject(env: { readonly JAZZ_BACKEND: BackendNamespace }) {
  const namespace = env.JAZZ_BACKEND;
  if (!namespace || typeof namespace.idFromName !== "function") {
    throw new Error(
      "jazzWorker: the Worker has no JAZZ_BACKEND Durable Object binding (class JazzBackend), which serves Jazz's HTTP stream sessions",
    );
  }
  return namespace.get(namespace.idFromName(BACKEND_OBJECT_NAME));
}

/** `pathname` below `basePath`, or null outside it. */
function innerPath(pathname: string, basePath: string): string | null {
  if (pathname === basePath) return "";
  return pathname.startsWith(`${basePath}/`) ? pathname.slice(basePath.length) : null;
}
