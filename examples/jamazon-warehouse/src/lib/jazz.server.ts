import permissions from "@/jazz.permissions.json" with { type: "json" };
import { app } from "@/jazz.generated";
import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { createRequire as createRequireFromModule } from "node:module";
import { jazzAppId, jazzStore } from "./config";

// Keep the NAPI load on the server, resolved from this app (a monorepo
// workaround: real apps just `import { createJazz } from "jazz-tools/backend"`).
const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
const { createJazz, createJazzClient, remote, files, sqlite } = createRequire(import.meta.url)(
  "jazz-tools/backend",
) as typeof import("jazz-tools/backend");

declare global {
  var __jamazonWarehouseJazz: Promise<Jazz> | undefined;
  var __jamazonWarehouseJazzClient: Promise<BackendClientSession> | undefined;
}

/**
 * The warehouse's Jazz, inside this Next app, mounted under `/jazz` (see
 * app/jazz/[...path]/route.ts): it serves sync and decides who a request is.
 * Reads and writes go through {@link jazzClient}. Shared across concurrent
 * requests and Next reloads.
 */
export function jazz(): Promise<Jazz> {
  const store = jazzStore();
  const pending = (globalThis.__jamazonWarehouseJazz ??= createJazz({
    app,
    permissions,
    store:
      store.kind === "remote"
        ? remote({ ...store, appId: jazzAppId })
        : sqlite({ path: store.path, blobs: files() }),
    // Better Auth's session cookie decides who the operator is.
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
  // A failed start must not poison later requests.
  pending.catch(() => {
    if (globalThis.__jamazonWarehouseJazz === pending)
      globalThis.__jamazonWarehouseJazz = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process. Its `db` holds backend
 * authority: Better Auth stores its rows through it and the bootstrap route
 * seeds and staffs warehouses with it. One per process, shared like `jazz()`.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalThis.__jamazonWarehouseJazzClient ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalThis.__jamazonWarehouseJazzClient === pending)
      globalThis.__jamazonWarehouseJazzClient = undefined;
  });
  return pending;
}
