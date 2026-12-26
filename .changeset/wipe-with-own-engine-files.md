---
"jazz-tools": patch
---

With your own engine files (`runtimeSources` with `baseUrl` or `wasmUrl`), signing out with `clearOnSignOut` now wipes the account's local data. Before, the wipe failed with "incompatible WASM asset source for this SharedWorker": the data stayed until the app's next page load, and signing in again on that page failed too. Expo web apps were affected without any setting, because Jazz names the engine file itself there.
