/**
 * Your app on Cloudflare: your backend and its Jazz core in one Worker.
 *
 * ```ts
 * import { createJazz, createJazzClient } from "jazz-tools/backend";
 * import { durableObjects, jazzWorker } from "jazz-tools/cloudflare";
 *
 * const worker = jazzWorker((env: Env) => {
 *   const jazz = createJazz({ app, permissions, authenticate, store: durableObjects({ binding: env.JAZZ }) });
 *   return { jazz, fetch: routes(jazz).fetch };
 * }, { blobs: "sqlite" });
 * export const { JazzCore, JazzBackend } = worker;
 * export default worker;
 * ```
 *
 * with the Durable Object bindings `JAZZ` (class `JazzCore`) and
 * `JAZZ_BACKEND` (class `JazzBackend`), both SQLite-backed
 * (`new_sqlite_classes`), and an explicit blob destination
 * for large values. There is no secret to set: `durableObjects()` gets the
 * core's from the core, over its binding. Only workerd loads this module
 * (the `workerd` export condition).
 *
 * @experimental
 */
import { createJazzCore, type JazzCoreEnv } from "jazz-wasm/durable-object";

import {
  jazzBackend,
  jazzWorkerFetch,
  type BackendNamespace,
  type JazzBackendApp,
} from "../backend/workerd-backend.js";

export { jazzBackend, jazzWorkerFetch, type BackendNamespace, type JazzBackendApp };
export { durableObjects } from "../backend/durable-objects-provider.js";
export { createJazzCore, r2, routeJazzRequest, type JazzCoreEnv } from "jazz-wasm/durable-object";
export { s3, vercelBlob } from "../backend/blobs.js";

/** The bindings a `jazzWorker` Worker has: the core's, and the backend object's. */
export interface JazzWorkerEnv extends JazzCoreEnv {
  readonly JAZZ_BACKEND: BackendNamespace;
}

export interface JazzWorker<Env extends JazzWorkerEnv> {
  /**
   * The Worker's `fetch`: Jazz's routes in the Worker itself, its HTTP
   * stream sessions in the `JazzBackend` object, and everything else to the
   * app's own `fetch`.
   */
  fetch(request: Request, env: Env): Promise<Response>;
  /** The core's Durable Object class: export it as `JazzCore`. */
  readonly JazzCore: ReturnType<typeof createJazzCore<Env>>;
  /**
   * The Durable Object class that serves Jazz's HTTP stream sessions (the
   * fallback for clients whose network blocks WebSockets): export it as
   * `JazzBackend`.
   */
  readonly JazzBackend: ReturnType<typeof jazzBackend<Env>>;
}

/**
 * The app's Worker. `make` runs with the Worker's `env` once per Worker
 * isolate (and once in the `JazzBackend` object), and returns the app's Jazz
 * (`createJazz`, usually with `durableObjects({ binding: env.JAZZ })`) and
 * its own routes (`fetch`, for every request outside the Jazz's `/jazz`).
 *
 * The Worker serves every request on its own, and an isolate serves many
 * at once: nothing one request opens may be used by another. So open what
 * a route needs inside the route, such as a client of the Jazz
 * (`createJazzClient({ app, permissions, jazz })`), and close it before the
 * route returns.
 *
 * Export the result as the Worker's default, and its `JazzCore` and
 * `JazzBackend` under those names: a renamed class is a new, empty app.
 */
export function jazzWorker<Env extends JazzWorkerEnv>(
  make: (env: Env) => JazzBackendApp,
  options: Parameters<typeof createJazzCore<Env>>[0],
): JazzWorker<Env> {
  return {
    fetch: jazzWorkerFetch(make),
    JazzCore: createJazzCore<Env>(options),
    JazzBackend: jazzBackend(make),
  };
}
