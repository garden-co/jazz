---
"jazz-tools": patch
---

An edit is no longer reported as refused when the server has the edit it was made on, but the browser's shared worker or the native relay has lost it. The worker used to refuse such an edit itself. Now the worker passes it on, and the server decides.

If the server doesn't have the earlier edit either, it refuses the new one, and the app hears of it through `wait({ tier: "global" })` or `onMutationError`, as before. Two cases are unchanged, and there the worker still refuses the edit: while it has no connection to the server, and in tables that keep only the latest version (`.history("latest")`).
