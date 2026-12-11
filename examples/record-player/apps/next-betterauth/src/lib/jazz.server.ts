import { app } from "../../jazz.generated";
import permissions from "../../jazz.permissions.json" with { type: "json" };
import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { createRequire as createRequireFromModule } from "node:module";
import { readConfig } from "./config.mjs";

// Keep the NAPI load on the server, resolved from this app (a monorepo
// workaround: real apps just `import { createJazz } from "jazz-tools/backend"`).
const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
const { createJazz, createJazzClient, remote, files, sqlite } = createRequire(import.meta.url)(
  "jazz-tools/backend",
) as typeof import("jazz-tools/backend");

declare global {
  var __recordPlayerJazz: Promise<Jazz> | undefined;
  var __recordPlayerJazzClient: Promise<BackendClientSession> | undefined;
}

/**
 * RecordPlayer's Jazz, inside this Next app, mounted under `/jazz` (see
 * app/jazz/[...path]/route.ts). Shared across concurrent requests and Next
 * hot reloads.
 */
export function jazz(): Promise<Jazz> {
  // Throws (fails closed) on an incomplete configuration.
  const config = readConfig();
  const pending = (globalThis.__recordPlayerJazz ??= createJazz({
    app,
    permissions,
    store: config.remote
      ? remote({ ...config.remote, appId: config.appId })
      : sqlite({ path: config.dataPath, blobs: files() }),
    // Better Auth's session cookie decides who the listener is.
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
    if (globalThis.__recordPlayerJazz === pending) globalThis.__recordPlayerJazz = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process: Better Auth persists its
 * rows through its `db`, with backend authority. One per process, shared like
 * `jazz()`.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalThis.__recordPlayerJazzClient ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalThis.__recordPlayerJazzClient === pending)
      globalThis.__recordPlayerJazzClient = undefined;
  });
  return pending;
}
