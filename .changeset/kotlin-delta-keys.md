---
"jazz-tools": patch
---

**Kotlin: a subscription's `Delta` says which result changed.** `Delta` has `addedKeys`, `updatedKeys` and `removedKeys`, parallel to `added`, `updated` and `removed`, as in Go. In a history or a union one row can be several results with the same id, so `removed` alone couldn't say which version left. With an older `jazz-ffi` the keys are only the rows' ids.

Code that uses a `Delta` needs no change. A delta that you build or copy has no keys of its own: its `removedKeys` is its `removed`, and the other two are empty.
