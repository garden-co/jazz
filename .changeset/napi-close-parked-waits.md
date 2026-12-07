---
"jazz-tools": patch
"jazz-wasm": patch
"jazz-napi": patch
---

A Node or Bun process no longer aborts at exit (SIGABRT, exit code 134) when a write wait such as `insert(...).wait({ tier: "global" })` is still pending as its database closes. Closing a database now ends the waits still pending on it: such a wait (in practice a `global` one the server hasn't accepted yet) rejects with the native error "database is closed" (code `storage`) instead of never settling, and the closed database is released at once instead of at thread exit. Code that catches the TS adapter's "Wait for transaction failed: native runtime is closed" for a wait made before close sees this error instead. Writes that were made are kept and sync on the next open. Dropping a database during thread teardown no longer touches already-destroyed thread-local state either.
