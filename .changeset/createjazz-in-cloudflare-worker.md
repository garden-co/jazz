---
"jazz-tools": patch
---

`createJazz` runs in a Cloudflare Worker (experimental): under the `workerd` condition, `jazz-tools/backend` runs on jazz-wasm instead of jazz-napi. `jazzWorkerFetch(make)` serves your `createJazz`'s routes and your own in the Worker itself, `jazzBackend(make)` makes the Durable Object class that serves HTTP stream sessions, and `durableObjects({ binding: env.JAZZ, secret })` reaches a `JazzCore` Durable Object in the same Worker. See the Cloudflare deployment page.

Backend requests to a core (`remote()`, `vercel()`, `durableObjects()`) refuse a redirect with `the Jazz core at <url> answered with a redirect` instead of fetch's own error: they use `redirect: "manual"` now, since Cloudflare Workers don't support `"error"`. They still never follow one.
