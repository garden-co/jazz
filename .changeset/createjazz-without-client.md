---
"jazz-tools": minor
---

**Breaking:** `createJazz` no longer opens a Jazz client of its own. It serves Jazz's routes, decides who each request is with your `authenticate`, and publishes your permissions; the code that reads and writes your app's data opens a client of it. `jazz.db`, `jazz.forReqUser(request)` and `jazz.withAttribution(request)` are removed, on every host:

```ts
const jazz = createJazz({ app, permissions, store, authenticate });
const client = await createJazzClient({ app, permissions, jazz, driver: { type: "memory" } });

client.db; // was jazz.db
const session = await jazz.sessionFor(request); // null when signed out
if (session) {
  await client.forUser(session); // was jazz.forReqUser(request)
  client.withAttribution(session); // was jazz.withAttribution(request)
}
```

`jazz.sessionFor(request)` answers `null` for a signed-out request (where `forReqUser` threw `signed_out`) and throws `NoJazzAccountError` for a user without an account. It takes a device account's `Authorization: Bearer` proof only with `{ deviceAccounts: true }`, which `forReqUser` always did. A client of a Jazz needs no token or server URL, and checks that its permissions are the ones the Jazz publishes (`bundle_mismatch` otherwise). `jazz-tools/effect/backend` keeps `JazzBackend.forReqUser` and `withAttribution`; `JazzBackend.fromJazz` and `layerJazz` now take the client too, and `JazzBackend.layer` opens one.

**Breaking provider imports:** Import `vercel`, `perBranch`, `vercelBlob` and their Vercel types from `jazz-tools/vercel`, `rivet` from `jazz-tools/rivet`, and `durableObjects` from `jazz-tools/cloudflare`. Import the Worker routing helpers (`jazzBackend`, `jazzWorkerFetch` and their types) from `jazz-tools/cloudflare` too. The `jazz-tools/durable-object` entry point has been removed. Its core, routing and blob helpers are available from `jazz-tools/cloudflare`. Shared APIs such as `createJazz`, `createJazzClient`, `remote`, `sqlite` and `s3` are still exported by `jazz-tools/backend`.

**Cloudflare (experimental):** the Worker serves `createJazz`'s routes itself, so a browser's open sync socket costs Workers CPU time only when it carries a message, and no Durable Object stays awake for it. `jazzWorker(make)` returns `{ fetch, JazzCore, JazzBackend }` as before, and `make` now runs once per Worker isolate: open a client inside each route that needs one and close it before answering. The `JazzBackend` Durable Object only serves the HTTP stream, the fallback for networks that block WebSockets, and is awake only while a stream is open. Wiring it by hand, `jazzWorkerFetch(make)` replaces `routeToJazzBackend`, and `jazzBackend(make)` no longer takes `idleCloseSeconds`. Give the core `durableObjects({ lifecycle: "hibernate" })` so it sleeps between messages too.
