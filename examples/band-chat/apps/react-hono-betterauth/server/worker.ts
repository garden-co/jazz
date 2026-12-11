// BandChat entirely on Cloudflare: one Worker with
// - JazzCore: the app's Jazz core, in a SQLite-backed Durable Object;
// - the app's backend (createJazz, Better Auth and the Hono routes), in the
//   Worker itself;
// - JazzBackend: a second Durable Object that serves only Jazz's HTTP stream
//   sessions (the fallback for networks that block WebSockets);
// - the built SPA from static assets: wrangler sends only /api, /jazz and
//   /health to the Worker (`run_worker_first`).
// See wrangler.jsonc for the bindings and README.md ("Deploy to Cloudflare").
import { betterAuth } from "better-auth";
import type { Db } from "jazz-tools";
import { Hono } from "hono";
import { jazzAdapter } from "jazz-tools/better-auth-adapter";
import { createJazz, createJazzClient, durableObjects } from "jazz-tools/backend";
import { jazzWorker, type JazzWorkerEnv } from "jazz-tools/cloudflare";
import { r2 } from "jazz-tools/durable-object";
import { app } from "../jazz.generated";
import permissions from "../jazz.permissions.json" with { type: "json" };

interface Env extends JazzWorkerEnv {
  JAZZ_BLOBS: NonNullable<JazzWorkerEnv["JAZZ_BLOBS"]>;
  /** The app's public origin, e.g. https://band-chat.example.workers.dev. */
  APP_ORIGIN: string;
  BETTER_AUTH_SECRET: string;
}

const worker = jazzWorker(
  (env: Env) => {
    for (const name of ["APP_ORIGIN", "BETTER_AUTH_SECRET"] as const) {
      if (!env[name]) throw new Error(`BandChat on Cloudflare must set ${name} (see README.md)`);
    }
    const jazz = createJazz({
      app,
      permissions,
      store: durableObjects({ binding: env.JAZZ }),
      // Better Auth's session cookie decides who the user is.
      authenticate: (request) =>
        withAuth(async (auth) => {
          const session = await auth.api.getSession({ headers: request.headers });
          return session
            ? {
                userId: session.user.id,
                expiresAt: Math.floor(session.session.expiresAt.getTime() / 1000),
              }
            : null;
        }),
    });
    const authWith = (db: Db) =>
      betterAuth({
        baseURL: env.APP_ORIGIN,
        trustedOrigins: [env.APP_ORIGIN],
        secret: env.BETTER_AUTH_SECRET,
        // Better Auth's tables live in BandChat's own Jazz, as on Node.
        database: jazzAdapter({ db: () => db, schema: app.wasmSchema }),
        emailAndPassword: {
          enabled: true,
          autoSignIn: true,
          minPasswordLength: 8,
          requireEmailVerification: false,
        },
      });
    // Better Auth reaches the Jazz through a client of it. The isolate serves
    // many requests at once and nothing one request opens may outlive it, so
    // each use opens its own client, and closes it (its writes uploaded)
    // before the request returns.
    async function withAuth<T>(use: (auth: ReturnType<typeof authWith>) => Promise<T>) {
      const client = await createJazzClient({ app, permissions, jazz, driver: { type: "memory" } });
      try {
        return await use(authWith(client.db));
      } finally {
        await client.close();
      }
    }

    const routes = new Hono();
    routes.get("/health", (c) => c.text("ok"));
    routes.on(["GET", "POST"], "/api/auth/*", (c) => withAuth((auth) => auth.handler(c.req.raw)));
    // `/jazz` itself is served by jazzWorker (sync sockets and requests).
    return { jazz, fetch: routes.fetch };
  },
  { blobs: (env) => r2(env.JAZZ_BLOBS) },
);

export const { JazzCore, JazzBackend } = worker;
export default worker;
