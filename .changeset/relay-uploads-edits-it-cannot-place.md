---
"jazz-tools": patch
---

Edits made offline are no longer refused when the browser's shared worker or the native relay has lost the row they were made on. They are saved and uploaded, and the server decides.

**Going back to 2.0.0-beta.12 or older** while such an edit is still waiting to upload: the edit still reaches the server, but syncing can then stop until the app restarts (in a browser, until all its tabs are closed). Until then, new changes don't arrive, and a counter can show too high a value. After a restart, everything syncs again.
