---
"jazz-tools": patch
---

On a backend, `onMutationError` now also reports a write that failed before it was sent, to the listeners of the user or backend that made it.
