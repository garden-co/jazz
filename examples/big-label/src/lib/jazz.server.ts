import { app } from "../../jazz.generated";
import permissions from "../../jazz.permissions.json" with { type: "json" };
import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { createRequire as createRequireFromModule } from "node:module";
import { jazzConfig } from "./jazz-config";

// Keep the N-API backend runtime external to Next/Turbopack. This mirrors how
// an app consumes the published package, rather than bundling a platform .node
// asset into a route chunk.
const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
const { createJazz, createJazzClient, memory, remote, files, sqlite } = createRequire(
  import.meta.url,
)("jazz-tools/backend") as typeof import("jazz-tools/backend");

declare global {
  var __bigLabelJazz: Promise<Jazz> | undefined;
  var __bigLabelJazzClient: Promise<BackendClientSession> | undefined;
}

/**
 * BigLabel's Jazz, inside this Next app, mounted under `/jazz` (see
 * app/jazz/[...path]/route.ts). It serves sync and decides who a request is
 * (`sessionFor`); reads and writes go through {@link jazzClient}. Shared
 * across concurrent requests and Next hot reloads.
 */
export function jazz(): Promise<Jazz> {
  const config = jazzConfig();
  const pending = (globalThis.__bigLabelJazz ??= createJazz({
    app,
    permissions,
    store: config.remote
      ? remote({ ...config.remote, appId: config.appId })
      : process.env.NODE_ENV === "test"
        ? memory()
        : sqlite({ path: config.dataPath!, blobs: files() }),
    // Better Auth's session cookie decides who the user is.
    authenticate: async (request) => {
      const { auth } = await import("./auth");
      const session = await auth.api.getSession({ headers: request.headers });
      return session
        ? {
            userId: session.user.id,
            expiresAt: Math.floor(session.session.expiresAt.getTime() / 1000),
          }
        : null;
    },
  }).ready());
  // A failed start must not poison every later request.
  pending.catch(() => {
    if (globalThis.__bigLabelJazz === pending) globalThis.__bigLabelJazz = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process. Its `db` holds backend
 * authority: Better Auth persists its rows through it, and the API routes
 * bootstrap labels with it. `forUser(await (await jazz()).sessionFor(request))`
 * reads as the signed-in user, under their permissions. One per process, shared
 * like `jazz()`.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalThis.__bigLabelJazzClient ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalThis.__bigLabelJazzClient === pending) globalThis.__bigLabelJazzClient = undefined;
  });
  return pending;
}
