import "server-only";

import { app as schemaApp } from "../jazz.generated";
import permissions from "../jazz.permissions.json" with { type: "json" };
import type { BackendClientSession, Db, Jazz } from "jazz-tools/backend";

// This is a workaround to resolve correctly NAPI modules in the monorepo
// Real-world apps should just `import { createJazz } from "jazz-tools/backend"`
import { createRequire as createRequireFromModule } from "node:module";
const createRequire =
  process.getBuiltinModule?.("module")?.createRequire ?? createRequireFromModule;
const { acceptDeviceAccounts, createJazz, createJazzClient, memory, files, sqlite } = createRequire(
  import.meta.url,
)("jazz-tools/backend") as typeof import("jazz-tools/backend");

type GlobalJazz = typeof globalThis & {
  __jazzNextCsrSsr?: Promise<Jazz>;
  __jazzNextCsrSsrClient?: Promise<BackendClientSession>;
};
const globalState = globalThis as GlobalJazz;

/**
 * Jazz, inside this Next app: browsers sync with it under `/jazz` (see
 * app/jazz/[...path]/route.ts), and server components and actions read and
 * write through a client of it (`getBackendDb`). There is no sign-in, so browsers are local-first
 * guests. Shared across requests and hot reloads.
 */
export function jazz(): Promise<Jazz> {
  const pending = (globalState.__jazzNextCsrSsr ??= createJazz({
    app: schemaApp,
    permissions,
    // No sign-in: every browser is a guest, so let guests sync.
    authenticate: acceptDeviceAccounts,
    store:
      process.env.JAZZ_IN_MEMORY === "1" ? memory() : sqlite({ path: ".jazz", blobs: files() }),
  }).ready());
  // A failed start must not poison every later request.
  pending.catch(() => {
    if (globalState.__jazzNextCsrSsr === pending) globalState.__jazzNextCsrSsr = undefined;
  });
  return pending;
}

/** The server's client of that Jazz, in this process: one per process, shared like `jazz()`. */
function jazzClient(): Promise<BackendClientSession> {
  const pending = (globalState.__jazzNextCsrSsrClient ??= jazz().then((jazz) =>
    createJazzClient({ app: schemaApp, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (globalState.__jazzNextCsrSsrClient === pending)
      globalState.__jazzNextCsrSsrClient = undefined;
  });
  return pending;
}

/** The backend's own database (backend authority), for server components and actions. */
export async function getBackendDb(): Promise<Db> {
  return (await jazzClient()).db;
}
