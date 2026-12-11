import { app } from "../../jazz.generated";
import permissions from "../../jazz.permissions.json" with { type: "json" };
import { assertConfiguration } from "./config.mjs";
import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { createRequire as createRequireFromModule } from "node:module";

// Keep the NAPI load on the server, resolved from this app (a monorepo
// workaround: real apps just `import { createJazz } from "jazz-tools/backend"`).
const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
const nodeRequire = createRequire(import.meta.url);
const { createJazz, createJazzClient, memory, remote, files, sqlite } = nodeRequire(
  "jazz-tools/backend",
) as typeof import("jazz-tools/backend");

declare global {
  var __bandChatJazz: Promise<Jazz> | undefined;
  var __bandChatJazzClient: Promise<BackendClientSession> | undefined;
}

/**
 * BandChat's Jazz, inside this Next app: one per process, shared across Next's
 * module graphs and reloads. Browsers sync with it under `/jazz`.
 */
export function jazz(): Promise<Jazz> {
  // Throws (fails closed) on an incomplete configuration.
  const config = assertConfiguration();
  const pending = (globalThis.__bandChatJazz ??= createJazz({
    app,
    permissions,
    store: config.remote
      ? remote({ url: config.remote.url, appId: config.appId, secret: config.remote.adminSecret })
      : process.env.NODE_ENV === "test"
        ? memory()
        : sqlite({ path: config.dataPath, blobs: files() }),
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
    if (globalThis.__bandChatJazz === pending) globalThis.__bandChatJazz = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process: its `db` holds backend
 * authority, and Better Auth persists its rows through it. One per process,
 * shared like `jazz()`.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalThis.__bandChatJazzClient ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalThis.__bandChatJazzClient === pending) globalThis.__bandChatJazzClient = undefined;
  });
  return pending;
}
