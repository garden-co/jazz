---
"jazz-tools": patch
"jazz-napi": patch
---

`createJazz` is synchronous and opens nothing when called, so a module can export `const jazz = createJazz({ ... })` and `export const { GET, POST, DELETE } = jazz.next()` at its top level, with no `await`, `globalThis` cache or wrapper. The store opens on first use: a request, `createJazzClient({ jazz })`, `sessionFor`, `accountFor`, `linkIdentity`, or `await jazz.ready()` (which resolves to the Jazz, to fail at startup or to read `appId`). `jazz.appId` is known once the store has opened, and throws before.

A process runs one Jazz per store (a `sqlite()` directory, a `vercel()` core): a later `createJazz` for it, as a dev server's hot reload or another module graph makes, returns the same Jazz and applies that call's app, permissions and options on its next use. Store settings that would need another core are refused while it is open; a credential hook is not such a setting, so the open store calls the latest call's. A reload that publishes another bundle leaves the clients already open on the old one working: open a new client with the new permissions for new work. Each `remote()` and `memory()` store stays its own.

A socket held while the store opens closes (1013) past 4 MiB. A failed open is tried again after a backoff (1s, doubling to 30s) rather than on every request, or at once by a later `createJazz`. `jazz.close()` waits at most 30s for an open in progress. A `createJazz` for the store while it closes opens once the close has let go of it.
