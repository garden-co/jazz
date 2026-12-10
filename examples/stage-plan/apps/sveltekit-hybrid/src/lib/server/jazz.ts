import {
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  remote,
  files,
  sqlite,
  type BackendClientSession,
  type Jazz,
} from "jazz-tools/backend";
import { app } from "../../../jazz.generated";
import permissions from "../../../jazz.permissions.json" with { type: "json" };
import { serverConfig } from "./config";

let pending: Promise<Jazz> | undefined;
let client: Promise<BackendClientSession> | undefined;

/**
 * StagePlan's Jazz, inside this SvelteKit server: one per process, mounted
 * under `/jazz` by src/hooks.server.ts. Browsers sync with the app's own
 * origin, and the data lives in a local SQLite directory unless
 * JAZZ_SERVER_URL names a sync server.
 */
export function jazz(): Promise<Jazz> {
  if (pending) return pending;
  const config = serverConfig();
  const started = createJazz({
    app,
    permissions,
    store: config.remote
      ? remote({ url: config.remote.url, appId: config.appId, secret: config.remote.adminSecret })
      : sqlite({ path: config.dataPath, blobs: files() }),
    // Better Auth's session cookie decides who the user is. Guests have no
    // session and keep their device account.
    authenticate: async (request) => {
      const { auth } = await import("./auth");
      const session = await auth().api.getSession({ headers: request.headers });
      // Signed out: a device-account guest, until sign-up links its account.
      return session
        ? {
            userId: session.user.id,
            expiresAt: Math.floor(session.session.expiresAt.getTime() / 1000),
          }
        : acceptDeviceAccounts(request);
    },
  }).ready();
  pending = started;
  // A failed start must not poison every later request.
  started.catch(() => {
    if (pending === started) pending = undefined;
  });
  return started;
}

/**
 * This server's client of StagePlan's Jazz, one per process: its `db` holds
 * backend authority (Better Auth persists its rows through it).
 */
export function jazzClient(): Promise<BackendClientSession> {
  const opening = (client ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  // A failed open must not poison every later request.
  opening.catch(() => {
    if (client === opening) client = undefined;
  });
  return opening;
}
