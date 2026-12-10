import { app } from "@/jazz.generated";
import permissions from "@/jazz.permissions.json" with { type: "json" };
import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { createRequire as createRequireFromModule } from "node:module";
import { jazzConfig } from "@/lib/jazz-config";

const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
// Load the backend through Node at runtime, never through the bundler: Turbopack
// bundles a static "jazz-tools/backend" import (and jazz-napi with it) despite
// serverExternalPackages, and then fails to resolve the native binding.
const { createJazz, createJazzClient, remote, files, sqlite } = createRequire(import.meta.url)(
  "jazz-tools/backend",
) as typeof import("jazz-tools/backend");

declare global {
  var __wequencerJazz: Promise<Jazz> | undefined;
  var __wequencerJazzClient: Promise<BackendClientSession> | undefined;
}

/**
 * Wequencer's Jazz, inside this Next app, mounted under `/jazz` (see
 * app/jazz/[...path]/route.ts): it serves sync and decides who a request is.
 * Reads and writes go through {@link jazzClient}. Shared across concurrent
 * requests and Next hot reloads.
 */
export function jazz(): Promise<Jazz> {
  const config = jazzConfig();
  const pending = (globalThis.__wequencerJazz ??= createJazz({
    app,
    permissions,
    store: config.remote
      ? remote({ ...config.remote, appId: config.appId })
      : sqlite({ path: config.dataPath!, blobs: files() }),
    // Better Auth's session cookie decides who the bandmate is.
    authenticate: async (request) => {
      const { auth } = await import("@/lib/auth");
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
    if (globalThis.__wequencerJazz === pending) globalThis.__wequencerJazz = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process. Its `db` holds backend
 * authority: Better Auth persists its rows through it, and it writes profiles.
 * One per process, shared like `jazz()`.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalThis.__wequencerJazzClient ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalThis.__wequencerJazzClient === pending) globalThis.__wequencerJazzClient = undefined;
  });
  return pending;
}
