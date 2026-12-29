---
"jazz-tools": patch
---

An edit made on top of another tab's edit is no longer refused just because the browser's shared worker or the native relay lost that other edit. If the other tab is still open and its edit hasn't reached the server yet, that tab sends it again, and the worker now waits up to 5 seconds for it. Both edits are then saved in the right order. Before, the second edit was refused and undone if its tab reconnected first.

If the other tab is gone and its edit never reached the server, the edit is still refused, and the app still hears of it, now up to 5 seconds later (longer if edits from several closed tabs are missing), through `wait({ tier: "global" })` or `onMutationError`. It is also refused when the server has that edit, if the worker is offline or the table keeps only the latest version (`.history("latest")`). The error's `code` is now `write_rejected`; before, it was `protocol`. During the wait, that tab's later writes wait too. So do its new reads of the same tables that need the worker.
