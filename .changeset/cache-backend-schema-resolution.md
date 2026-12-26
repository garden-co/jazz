---
"jazz-tools": patch
---

Cache resolved schema, merged permissions, and shipped migrations on `JazzContext`, and short-circuit repeat schema identity checks in `BackendRuntimeSource.createClient()`, avoiding full-schema re-merging and serialization on every `forReqUser()`, `forSession()`, `asBackend()`, and `db()` call.
