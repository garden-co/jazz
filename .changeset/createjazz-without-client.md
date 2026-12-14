---
"jazz-tools": minor
---

**Breaking:** `createJazz` no longer opens a Jazz client of its own. It serves Jazz's routes, decides who each request is with your `authenticate`, and publishes your permissions; the code that reads and writes your app's data opens a client of it. Move database operations from `jazz` to the client on every host.

```ts
const jazz = createJazz({ app, permissions, store, authenticate });
const client = await jazz.createClient();

client.db; // was jazz.db
await client.forUser({ userId, claims }); // was jazz.forUser(userId, { claims })
const session = await jazz.sessionFor(request); // null when signed out or missing an account
if (session) {
  await client.forUser(session); // was jazz.forReqUser(request)
  await client.withAttribution(session); // was jazz.withAttribution(request)
}
```

**Breaking for existing backend clients:** Replace `client.forUser(userId)` with `client.forUser({ userId })` and `client.forUser(userId, { claims })` with `client.forUser({ userId, claims })`. Both `forUser` and `withAttribution` take one `UserContext` and return `Promise<Db>`. Pass the original `PublicSession` from `jazz.sessionFor(request)` to preserve the exact identity and claims.

**New account-ID support:** After verifying a grant for an existing Jazz account, including a device account, use `await client.forUser({ accountId })` to apply its permissions or `await client.withAttribution({ accountId })` to keep backend authority. Both record `{ issuer: "jazz:impersonation", subject: accountId }` as the author’s identity. Account impersonation supplies empty claims. Upgrade the core and main backend before using this feature from a remote client.

`jazz.createClient()` uses the app and permissions already published by Jazz and defaults to memory. Remote clients keep the existing `createJazzClient({ serverUrl, app, permissions, driver, credential })` API. Both return a `BackendClientSession`. Trusted clients can now use `await client.withAttribution({ userId })` or `await client.withAttribution({ accountId })` to keep backend authority and record authorship. A verified request session preserves the exact login and stays local to its process and app.

**Breaking:** Replace `await jazz.accountFor(request)` with `(await jazz.sessionFor(request))?.user ?? null`. A signed-out request and an authenticated user without a Jazz account both return `null`. Explicit user and account ID lookups still throw `NoJazzAccountError` for a missing account.

`jazz.sessionFor(request)` takes a device account's `Authorization: Bearer` proof only with `{ deviceAccounts: true }`, which `forReqUser` always did. `jazz-tools/effect/backend` keeps `JazzBackend.forReqUser` and `withAttribution`; `JazzBackend.fromJazz` and `layerJazz` now take the client too, and `JazzBackend.layer` opens one.

**Breaking provider imports:** Import `vercel`, `perBranch`, `vercelBlob` and their Vercel types from `jazz-tools/vercel`, `rivet` from `jazz-tools/rivet`, and `durableObjects` from `jazz-tools/cloudflare`. Import the Worker routing helpers (`jazzBackend`, `jazzWorkerFetch` and their types) from `jazz-tools/cloudflare` too. The `jazz-tools/durable-object` entry point has been removed. Its core, routing and blob helpers are available from `jazz-tools/cloudflare`. Shared APIs such as `createJazz`, `createJazzClient`, `remote`, `sqlite` and `s3` are still exported by `jazz-tools/backend`.

**Cloudflare (experimental):** the Worker serves `createJazz`'s routes itself, so a browser's open sync socket costs Workers CPU time only when it carries a message, and no Durable Object stays awake for it. `jazzWorker(make)` returns `{ fetch, JazzCore, JazzBackend }` as before, and `make` now runs once per Worker isolate: open a client inside each route that needs one and close it before answering. The `JazzBackend` Durable Object only serves the HTTP stream, the fallback for networks that block WebSockets, and is awake only while a stream is open. Wiring it by hand, `jazzWorkerFetch(make)` replaces `routeToJazzBackend`, and `jazzBackend(make)` no longer takes `idleCloseSeconds`. Give the core `durableObjects({ lifecycle: "hibernate" })` so it sleeps between messages too.
