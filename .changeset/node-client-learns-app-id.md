---
"jazz-tools": patch
---

A Node `createJazzClient` that names no `appId` (as in the docs' Node example) learns the app's id from its backend, as browsers do: its device accounts are founded under it and it encrypts under it, so it shares encrypted spaces with the app's browsers and its other clients. A client that names `appId` keeps it.
