/**
 * Jazz in a Cloudflare Worker: `createJazz` runs in a Durable Object (the
 * app's backend object), because a Worker can't use a socket one request
 * opened from another request, and a Jazz keeps its socket to the core open
 * across requests. The Worker's `fetch` forwards to that object; the object
 * serves Jazz's routes under `basePath` and hands everything else to the
 * app's own `fetch` (a Hono app, say), where `jazz.db` and `forReqUser` work.
 *
 * ```ts
 * import { createJazz, durableObjects, jazzBackend, routeToJazzBackend } from "jazz-tools/backend";
 * import { createJazzCore } from "jazz-tools/durable-object";
 * export const JazzCore = createJazzCore({ blobs: "sqlite" });
 *
 * export const JazzBackend = jazzBackend((env: Env) => {
 *   const jazz = createJazz({
 *     app, permissions, authenticate,
 *     store: durableObjects({ binding: env.JAZZ, secret: env.JAZZ_CORE_SECRET }),
 *   });
 *   return { jazz, fetch: honoApp(jazz).fetch };
 * });
 * export default { fetch: routeToJazzBackend };
 * ```
 *
 * with the bindings `JAZZ` (class `JazzCore`), `JAZZ_BACKEND` (class
 * `JazzBackend`) and the secret `JAZZ_CORE_SECRET`.
 */
import { jazzBusy, jazzClosing, type Jazz } from "./create-jazz.js";

/** What the app's backend object runs: its Jazz, and its own routes. */
export interface JazzBackendApp {
  readonly jazz: Jazz;
  /** The app's routes: everything outside `jazz.basePath`. */
  fetch?(request: Request): Response | Promise<Response>;
}

/** A Durable Object namespace binding, as `routeToJazzBackend` uses it. */
interface BackendNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): { fetch(request: Request): Promise<Response> };
}

/** The name of the app's one backend object. */
const BACKEND_OBJECT_NAME = "app";

/**
 * How long the backend object waits, once idle, before it closes its Jazz.
 * Long enough that a page reload, a tab coming back or a burst of API calls
 * reuses the open Jazz rather than opening a new one each time (an open asks
 * the core for its app id, publishes the bundle and opens a session); short
 * next to the 70 to 140 seconds Cloudflare waits before it evicts an idle
 * object, so it adds little to the duration billed after the last browser
 * leaves.
 */
const DEFAULT_IDLE_CLOSE_SECONDS = 30;

export interface JazzBackendOptions {
  /**
   * How many seconds the backend object stays idle (no browser sockets, no
   * requests in flight, no app subscriptions or open transactions on
   * `jazz.db`, no writes still on their way to the core) before it closes
   * its Jazz, so the object can be evicted and isn't billed. The next
   * request opens a new one with `make`. Default 30.
   */
  idleCloseSeconds?: number;
}

/**
 * The app's backend object class: export it from the Worker (as
 * `JazzBackend`, bound as `JAZZ_BACKEND`). `make` runs with the Worker's
 * `env` when the object first serves a request, and again after the object
 * closed its Jazz for being idle.
 *
 * A Jazz holds a socket to its core, and an object with an outgoing socket
 * open is never evicted. So once nothing uses it (no browser connected, no
 * requests, no subscriptions or transactions the app holds on `jazz.db`) for
 * `idleCloseSeconds`, the object closes its Jazz and forgets what `make`
 * returned: keep the Jazz, and anything holding it, inside `make`. A request
 * arriving meanwhile waits for the close, then gets a new Jazz. While any
 * browser is connected the object stays awake, and billed.
 */
export function jazzBackend<Env>(
  make: (env: Env) => JazzBackendApp,
  options: JazzBackendOptions = {},
): new (ctx: unknown, env: Env) => { fetch(request: Request): Promise<Response> } {
  const idleCloseSeconds = options.idleCloseSeconds ?? DEFAULT_IDLE_CLOSE_SECONDS;
  if (
    !(typeof idleCloseSeconds === "number" && idleCloseSeconds >= 0 && idleCloseSeconds < Infinity)
  ) {
    throw new TypeError(
      `jazzBackend(): idleCloseSeconds must be a number of seconds, 0 or more; got ${JSON.stringify(idleCloseSeconds)}`,
    );
  }
  const idleCloseMs = idleCloseSeconds * 1000;
  // Checked this often while the object has a Jazz: socket closes reach
  // the Jazz, not the object, so the object looks rather than being told.
  const checkEveryMs = Math.min(Math.max(idleCloseMs / 4, 50), 5_000);
  return class JazzBackend {
    #app: JazzBackendApp | undefined;
    /** The close of the previous Jazz, while it runs. */
    #closing: Promise<void> | undefined;
    /** Requests this object is serving now. */
    #inFlight = 0;
    /** When the object was last seen in use. */
    #lastBusy = 0;
    #timer: ReturnType<typeof setTimeout> | undefined;
    constructor(
      readonly ctx: unknown,
      readonly env: Env,
    ) {}

    async fetch(request: Request): Promise<Response> {
      this.#inFlight += 1;
      try {
        // A close under way finishes first: its Jazz is gone either way.
        while (this.#closing || this.#closedByApp()) await this.#closing;
        const app = (this.#app ??= make(this.env));
        if (underBasePath(new URL(request.url).pathname, app.jazz.basePath)) {
          return await serveJazz(app.jazz, request);
        }
        if (app.fetch) return await app.fetch(request);
        return new Response("Not found", { status: 404 });
      } finally {
        this.#inFlight -= 1;
        this.#lastBusy = Date.now();
        this.#watch();
      }
    }

    /** Look again in a while, unless a look is already due or there is no Jazz. */
    #watch(): void {
      if (this.#timer !== undefined || !this.#app) return;
      this.#timer = setTimeout(() => {
        this.#timer = undefined;
        this.#closeIfIdle();
      }, checkEveryMs);
    }

    /**
     * The app closed its Jazz itself: forget it, as after an idle close, so
     * the next request waits for that close and gets a new one.
     */
    #closedByApp(): boolean {
      const app = this.#app;
      const closed = app && jazzClosing(app.jazz);
      if (!closed) return false;
      this.#forget(closed);
      return true;
    }

    #closeIfIdle(): void {
      const app = this.#app;
      if (!app || this.#closing || this.#closedByApp()) return;
      const now = Date.now();
      let busy: boolean;
      try {
        busy = this.#inFlight > 0 || jazzBusy(app.jazz) !== undefined;
      } catch (error) {
        // Can't tell: keep the Jazz, and look again.
        console.error("jazz: could not tell whether the backend is idle", error);
        busy = true;
      }
      if (busy) this.#lastBusy = now;
      if (now - this.#lastBusy < idleCloseMs) return this.#watch();
      this.#forget(app.jazz.close());
    }

    /** Drop the app, and hold requests until `close` (its Jazz's) has finished. */
    #forget(close: Promise<void>): void {
      this.#app = undefined;
      const closing = close
        .catch((error: unknown) => console.error("jazz: the idle backend did not close", error))
        .finally(() => {
          if (this.#closing === closing) this.#closing = undefined;
        });
      this.#closing = closing;
    }
  };
}

/**
 * The Worker's `fetch`: every request goes to the app's backend object
 * (`env.JAZZ_BACKEND`).
 */
export function routeToJazzBackend(
  request: Request,
  env: { JAZZ_BACKEND: BackendNamespace },
): Promise<Response> {
  const namespace = env.JAZZ_BACKEND;
  if (!namespace || typeof namespace.idFromName !== "function") {
    throw new Error(
      "routeToJazzBackend: the Worker has no JAZZ_BACKEND Durable Object binding (class JazzBackend)",
    );
  }
  return namespace.get(namespace.idFromName(BACKEND_OBJECT_NAME)).fetch(request);
}

/**
 * Serve Jazz through its configured provider inside a Durable Object.
 */
export async function serveJazz(jazz: Jazz, request: Request): Promise<Response> {
  return jazz.handle(request);
}

function underBasePath(pathname: string, basePath: string): boolean {
  return pathname === basePath || pathname.startsWith(`${basePath}/`);
}
