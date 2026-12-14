---
"jazz-tools": minor
---

**Breaking changes to backend clients and provider imports**

`createJazz` still serves routes, authenticates requests with `authenticate` and publishes permissions. It no longer opens a client for you.

```ts
const jazz = createJazz({ app, permissions, store, authenticate });
const client = await jazz.createClient();
const db = client.db; // replaces jazz.db
```

`jazz.createClient()` reuses the published app and permissions and defaults to in-memory storage. Remote clients still use `createJazzClient({ serverUrl, app, permissions, driver, credential })`. Both return a `BackendClientSession`.

`await jazz.close()` drains pending writes and closes all clients opened with `jazz.createClient()`. Use `client.close()` to release one earlier. Remote clients still need their own `close()`.

**Migrate user and request operations**

Trusted clients accept `{ userId, claims? }`, `{ accountId }` or a verified `PublicSession` as a single `UserContext`. Both methods return `Promise<Db>` and record the user as the author. `forUser` applies the user's permissions. `withAttribution` keeps backend permissions.

| Before                                                                     | After                                            |
| -------------------------------------------------------------------------- | ------------------------------------------------ |
| `client.forUser(userId)`                                                   | `client.forUser({ userId })`                     |
| `jazz.forUser(userId, { claims })` or `client.forUser(userId, { claims })` | `client.forUser({ userId, claims })`             |
| `jazz.accountFor(request)`                                                 | `(await jazz.sessionFor(request))?.user ?? null` |
| `jazz.forReqUser(request)`                                                 | `client.forUser(session)`                        |
| `jazz.withAttribution(request)`                                            | `client.withAttribution(session)`                |

For request-based calls, resolve the session first with `await jazz.sessionFor(request)`.

- Handle `null` for signed-out callers and users without a Jazz account.
- Pass the original session within the same app and process to preserve the login and claims.
- To accept device account bearer tokens as `forReqUser` did, use `jazz.sessionFor(request, { deviceAccounts: true })`.

**New account ID support**

After verifying a grant for an existing account, including a device account, pass `{ accountId }` to either method. Jazz uses empty claims and records `{ issuer: "jazz:impersonation", subject: accountId }` as the author's identity. Upgrade the core and main backend before using this remotely.

**Update provider imports**

| Import from             | APIs                                                               |
| ----------------------- | ------------------------------------------------------------------ |
| `jazz-tools/vercel`     | `vercel`, `perBranch`, `vercelBlob` and their types                |
| `jazz-tools/rivet`      | `rivet`                                                            |
| `jazz-tools/cloudflare` | `durableObjects`, `jazzBackend`, `jazzWorkerFetch` and their types |

`jazz-tools/durable-object` has been removed. Its core, routing and blob helpers are available from `jazz-tools/cloudflare`. Shared APIs including `createJazz`, `createJazzClient`, `remote`, `sqlite` and `s3` stay in `jazz-tools/backend`.

**Cloudflare (experimental)**

- `jazzWorker(make)` still returns `{ fetch, JazzCore, JazzBackend }`. `make` now runs once per Worker isolate. Open a client inside each route that needs one and close it before returning.
- The Worker serves Jazz routes directly. Idle browser sync sockets consume no Workers CPU. Use `durableObjects({ lifecycle: "hibernate" })` to let the core sleep between messages. The `JazzBackend` Durable Object stays awake only for open HTTP streams, the fallback when networks block WebSockets.
- For manual setup, replace `routeToJazzBackend` with `jazzWorkerFetch(make)` and remove `idleCloseSeconds` from `jazzBackend(make)`.

**Update Effect integration (`jazz-tools/effect/backend`)**

Pass the client to `JazzBackend.fromJazz` and `layerJazz`. `JazzBackend.layer` opens one for you. `JazzBackend.forReqUser` and `withAttribution` remain available.
