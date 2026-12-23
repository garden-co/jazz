---
"jazz-tools": patch
---

`onMutationError` now also reports a write the server refuses after a `wait({ tier: "local" })` for it failed because the device could not store it. Before, that refusal could go unreported.
