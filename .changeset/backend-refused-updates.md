---
"jazz-tools": patch
"jazz-napi": patch
"jazz-wasm": patch
---

A backend acting for a user (`client.forUser(...)`) now reports refused updates the same way each time: `wait()` rejects with an `Error` whose `code` is `permission_denied`. Before, some were a `PersistedWriteRejectedError` instead. Check `code` in your error handling, not the error's class or `reason`. `onMutationError` receives these refusals on the user's own `Db`, and its `rows` now also names a row whose delete was refused.
