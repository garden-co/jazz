import { app } from "../../jazz.generated";
import permissions from "../../jazz.permissions.json" with { type: "json" };
import type { BackendClientSession, Jazz } from "jazz-tools/backend";

// This is a workaround to resolve correctly NAPI modules in the monorepo
// Real-world apps should just `import { createJazz } from "jazz-tools/backend"`
import { createRequire as createRequireFromModule } from "node:module";
const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
const nodeRequire = createRequire(import.meta.url);
const { acceptDeviceAccounts, createJazz, createJazzClient, memory, files, sqlite } = nodeRequire(
  "jazz-tools/backend",
) as typeof import("jazz-tools/backend");

declare global {
  var __authBetterAuthChatJazz: Promise<Jazz> | undefined;
  var __authBetterAuthChatJazzClient: Promise<BackendClientSession> | undefined;
}

// #region default-stack-create-jazz
/** One Jazz per process, shared across Next's module graphs and reloads. */
export function jazz(): Promise<Jazz> {
  const pending = (globalThis.__authBetterAuthChatJazz ??= createJazz({
    app,
    permissions,
    store: process.env.NODE_ENV === "test" ? memory() : sqlite({ path: ".jazz", blobs: files() }),
    // Better Auth's session cookie decides who the user is; its `role`
    // becomes the claim the chat permissions check.
    authenticate: async (request) => {
      const { auth } = await import("./auth");
      const session = await (await auth).api.getSession({ headers: request.headers });
      // Signed out: a guest on a device account, until sign-up links it.
      if (!session) return acceptDeviceAccounts(request);
      const role = (session.user as { role?: string | string[] | null }).role;
      return {
        userId: session.user.id,
        expiresAt: Math.floor(session.session.expiresAt.getTime() / 1000),
        claims: { role: Array.isArray(role) ? role[0] : (role ?? "") },
      };
    },
  }).ready());
  // A failed start must not poison every later request.
  pending.catch(() => {
    if (globalThis.__authBetterAuthChatJazz === pending)
      globalThis.__authBetterAuthChatJazz = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process: its `db` holds backend
 * authority, and Better Auth persists its rows through it. One per process,
 * shared like `jazz()`.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalThis.__authBetterAuthChatJazzClient ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalThis.__authBetterAuthChatJazzClient === pending)
      globalThis.__authBetterAuthChatJazzClient = undefined;
  });
  return pending;
}
// #endregion default-stack-create-jazz
