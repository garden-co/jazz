# BandChat (Vite React + Hono + Better Auth)

The same BandChat as [`../nextjs-betterauth`](../nextjs-betterauth), as a
single-page React app with Jazz running inside a Hono server. Read that app's
README for what BandChat demonstrates; this one only differs in how it is
wired.

- `server/jazz.ts` calls `createJazz`, and `server/index.ts` mounts it under
  `/jazz` (plain requests through `jazz.handle`, sync sockets through
  `jazz.attach(server)`), next to Better Auth at `/api/auth/*`. The browser
  talks only to this app's own origin.
- Better Auth's tables live in BandChat's own Jazz, written through the
  server's client of it (`createJazzClient({ app, permissions, jazz })`), and
  `authenticate` reads the Better Auth session cookie. No JWTs.
- In production the Hono server also serves the built SPA from `dist/`. In
  development Vite serves the app on http://127.0.0.1:3000 and proxies `/api`
  and `/jazz` to the Hono server on port 3001.

## Run it

```sh
pnpm dev          # http://127.0.0.1:3000, data in .jazz/, local secrets generated
pnpm build        # checks the deployment config, then builds dist/
pnpm start        # production server on APP_ORIGIN's port (or PORT)
pnpm test:e2e     # Playwright smoke against `pnpm dev`
```

Deployments set `APP_ORIGIN`, `JAZZ_APP_ID` and `BETTER_AUTH_SECRET`, and
optionally `JAZZ_SERVER_URL` with the app's secrets (see `.env.example`).

## Deploy to Cloudflare

The same app runs entirely on Cloudflare, in one Worker (`server/worker.ts`,
`wrangler.jsonc`). There is no Node server and no Vercel:

- `JazzCore`, a SQLite-backed Durable Object, is the app's Jazz core and holds
  its data. Attachments and other large values go to an R2 bucket, bound as
  `JAZZ_BLOBS`; only their index stays in the object's SQLite.
- The Worker runs `createJazz` (on jazz-wasm), Better Auth and the Hono
  routes. A browser's sync socket is relayed to the core inside the request
  that holds it, and nothing a request opens outlives it: Better Auth opens
  a client of the Jazz (`createJazzClient`) for each use and closes it before
  the request returns.
- `JazzBackend`, a second Durable Object, serves only Jazz's HTTP stream
  sessions, the fallback for networks that block WebSockets: a stream's
  later requests must reach the instance that opened it.
- Static assets serve the built SPA; `/api`, `/jazz` and `/health` go to the
  Worker.

```sh
pnpm cf:dev                                 # local, with secrets from .dev.vars
npx wrangler secret put BETTER_AUTH_SECRET  # a random secret
pnpm cf:deploy                              # set APP_ORIGIN in wrangler.jsonc to the deployed URL first
```

For `pnpm cf:dev`, put the secret in `.dev.vars` (`BETTER_AUTH_SECRET=…`). The Worker, with its two wasm modules (core and
backend), is about 20 MB, under Workers' 64 MiB limit on every plan.
