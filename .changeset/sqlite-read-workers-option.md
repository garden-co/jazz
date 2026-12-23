---
"jazz-tools": patch
---

`sqlite({ readWorkers })` and `vercel({ readWorkers })` set how many read workers (experimental) the store's core runs beside its store thread: a count (`0` for none), `"off"` or `"auto"`, the same values as `JAZZ_READ_WORKERS`, which the option overrides. `vercel()` passes it to its Sandbox core (from the core's next start) and to its local store in dev. Unset, there are none; `"auto"` runs one per vCPU (2 to 4) on a `vercel()` core and one in a `sqlite()` store in your own process. The new `ReadWorkers` type is exported from `jazz-tools/backend`.
