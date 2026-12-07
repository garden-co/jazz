---
"jazz-tools": patch
"jazz-wasm": patch
"jazz-napi": patch
---

A Node or Bun process no longer aborts at exit (SIGABRT, exit code 134) when a write wait such as `insert(...).wait({ tier: "global" })` is still pending as its database closes. Closing a database now ends the waits still pending on it: they reject with "database is closed", and the closed database is released at once instead of at thread exit. Writes that were made are kept and sync on the next open. Dropping a database during thread teardown no longer touches already-destroyed thread-local state either.
