---
"jazz-tools": patch
---

Native setup docs and Go's `EndpointAppID`: configure native clients with the TypeScript backend's own app id (`remote()`'s `appId`, or `jazz.appId`); an endpoint-derived id isn't supported against TypeScript backends yet, and `memory()` backends can't be used with native clients.
