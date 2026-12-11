import {
  createJazz,
  createJazzClient,
  remote,
  files,
  sqlite,
  type BackendClientSession,
  type Jazz,
} from "jazz-tools/backend";
import { app } from "../jazz.generated";
import permissions from "../jazz.permissions.json" with { type: "json" };
import { serverConfig } from "./config";

let instance: Promise<Jazz> | undefined;
let client: Promise<BackendClientSession> | undefined;

/** StagePlan's Jazz, inside this Hono server. Browsers sync with it under `/jazz`. */
export function jazz(): Promise<Jazz> {
  const config = serverConfig();
  const pending = (instance ??= createJazz({
    app,
    permissions,
    store: config.remote
      ? remote({ url: config.remote.url, appId: config.appId, secret: config.remote.adminSecret })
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
    if (instance === pending) instance = undefined;
  });
  return pending;
}

/**
 * This server's client of StagePlan's Jazz, one per process: its `db` holds
 * backend authority (Better Auth persists its rows through it), and
 * `forUser` acts as a request's user.
 */
export function jazzClient(): Promise<BackendClientSession> {
  const pending = (client ??= jazz().then((jazz) =>
    createJazzClient({ app, permissions, jazz, driver: { type: "memory" } }),
  ));
  // A failed open must not poison every later request.
  pending.catch(() => {
    if (client === pending) client = undefined;
  });
  return pending;
}
