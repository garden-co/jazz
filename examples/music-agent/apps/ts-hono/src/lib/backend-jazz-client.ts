import { app } from "@/jazz.generated";
import permissions from "@/jazz.permissions.json" with { type: "json" };
import {
  createJazz,
  createJazzClient,
  remote,
  files,
  sqlite,
  type BackendClientSession,
  type Jazz,
} from "jazz-tools/backend";
import { jazzAppId } from "./jazz-env";

let instance: Promise<Jazz> | undefined;
let client: Promise<BackendClientSession> | undefined;

/**
 * MusicAgent's Jazz, inside this Hono server and mounted under `/jazz`: one
 * per server process. It serves sync and decides who a request is; reads and
 * writes go through {@link backendJazzClient}.
 *
 * Data lives in local SQLite (`.jazz/`) unless JAZZ_SERVER_URL names a sync
 * server such as Jazz Cloud, reached with the app's admin secret.
 */
export function backendJazz(): Promise<Jazz> {
  const url = process.env.JAZZ_SERVER_URL;
  const pending = (instance ??= createJazz({
    app,
    permissions,
    store: url
      ? remote({ url, appId: jazzAppId, secret: requiredSecret("JAZZ_ADMIN_SECRET") })
      : sqlite({ path: process.env.JAZZ_DATA_PATH || ".jazz", blobs: files() }),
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
  // A failed start must not poison all later requests.
  pending.catch(() => {
    if (instance === pending) instance = undefined;
  });
  return pending;
}

/**
 * The server's client of that Jazz, in this process: one per server process,
 * shared by auth, bootstrap and the agent runner. Its `db` holds backend
 * authority.
 */
export function backendJazzClient(): Promise<BackendClientSession> {
  const pending = (client ??= backendJazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  pending.catch(() => {
    if (client === pending) client = undefined;
  });
  return pending;
}

function requiredSecret(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} must be set when JAZZ_SERVER_URL is`);
  return value;
}
